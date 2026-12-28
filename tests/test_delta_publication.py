import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd

deltalake = pytest.importorskip("deltalake")

PARTITIONED = {"orders": {"partition_by": ["o_orderstatus", "o_orderpriority"], "sort": ["o_orderkey"]}}
INTEGER_PARTITION = {"customer": {"partition_by": ["c_nationkey"], "sort": ["c_custkey"]}}


def stage(root, table="orders", benchmark="tpch", sf=0.01, **kwargs):
    return bd.stage_table(benchmark, table, sf, root, format="delta", **kwargs)


def commit(root, receipts, **kwargs):
    return json.loads(bd.commit_table(root, receipts, **kwargs))


def source(table="orders", benchmark="tpch", sf=0.01, **kwargs):
    return pa.RecordBatchReader.from_stream(bd.generate_table(benchmark, table, sf, **kwargs)).read_all()


def rows(table, key):
    return sorted(table.to_pylist(), key=lambda row: row[key])


def actions(table):
    result = table.get_add_actions(flatten=True)
    return (result if isinstance(result, pa.Table) else pa.table(result)).to_pylist()


@pytest.mark.parametrize(
    "table, column", [("trips", "total_amount"), ("green_trips", "ehail_fee"), ("hvfhv_trips", "driver_pay")]
)
def test_nyctaxi_money_is_declared_as_decimal(tmp_path, table, column):
    commit(tmp_path, [stage(tmp_path, table=table, benchmark="nyctaxi")], expected_version=-1)
    published = deltalake.DeltaTable(tmp_path)
    types = {field.name: str(field.type) for field in published.schema().fields}
    assert types[column] == 'PrimitiveType("decimal(10,2)")'
    assert rows(published.to_pyarrow_table(), "trip_id") == rows(source(table, "nyctaxi"), "trip_id")


def test_complete_rows_files_and_exact_statistics(tmp_path):
    receipt = stage(tmp_path, parts=3)
    result = commit(tmp_path, [receipt], expected_version=-1)
    assert result["version"] == 0
    log = Path(result["metadata_path"])
    assert log.parent == tmp_path / "_delta_log" and log.name == "00000000000000000000.json"
    table = deltalake.DeltaTable(tmp_path)
    assert table.version() == 0
    assert rows(table.to_pyarrow_table(), "o_orderkey") == rows(source(), "o_orderkey")

    adds = actions(table)
    assert len(adds) == 3
    assert sum(add["num_records"] for add in adds) == source().num_rows
    for add in adds:
        data = pq.read_table(tmp_path / add["path"])
        assert add["size_bytes"] == (tmp_path / add["path"]).stat().st_size
        assert add["num_records"] == data.num_rows
        for column in ("o_orderkey", "o_totalprice", "o_orderdate", "o_orderstatus", "o_comment"):
            bounds = pc.min_max(data[column]).as_py()
            assert add[f"min.{column}"] == bounds["min"], column
            assert add[f"max.{column}"] == bounds["max"], column
            assert add[f"null_count.{column}"] == data[column].null_count


@pytest.mark.parametrize(
    ("benchmark", "name", "layout", "key", "columns"),
    [
        ("tpch", "orders", PARTITIONED, "o_orderkey", ["o_orderstatus", "o_orderpriority"]),
        ("tpch", "customer", INTEGER_PARTITION, "c_custkey", ["c_nationkey"]),
    ],
)
def test_composite_and_typed_partitions_prune_without_losing_rows(tmp_path, benchmark, name, layout, key, columns):
    receipt = stage(tmp_path, name, benchmark, parts=3, layout=layout)
    commit(tmp_path, [receipt], expected_version=-1)
    table = deltalake.DeltaTable(tmp_path)
    assert table.metadata().partition_columns == columns
    expected = rows(source(name, benchmark), key)
    assert rows(table.to_pyarrow_table(), key) == expected

    adds = actions(table)
    assert len(adds) > 1
    for add in adds:
        assert all(f"partition.{column}" in add for column in columns)
        assert not set(columns) & set(pq.read_schema(tmp_path / add["path"]).names)

    target = adds[0]
    filters = [(column, "=", str(target[f"partition.{column}"])) for column in columns]
    selected = [
        add for add in adds if all(add[f"partition.{column}"] == target[f"partition.{column}"] for column in columns)
    ]
    assert len(table.file_uris(partition_filters=filters)) == len(selected)
    assert len(selected) < len(adds)
    pruned = table.to_pyarrow_table(partitions=filters)
    assert pruned.num_rows == sum(add["num_records"] for add in selected)
    assert rows(pruned, key) == [
        row for row in expected if all(str(row[column]) == str(target[f"partition.{column}"]) for column in columns)
    ]


def test_statistics_prune_file_scans(tmp_path):
    receipt = stage(tmp_path, parts=3)
    commit(tmp_path, [receipt], expected_version=-1)
    table = deltalake.DeltaTable(tmp_path)
    adds = sorted(actions(table), key=lambda add: add["min.o_orderkey"])
    cutoff = adds[-1]["min.o_orderkey"]
    expected = [row for row in rows(source(), "o_orderkey") if row["o_orderkey"] >= cutoff]
    dataset = table.to_pyarrow_dataset()
    selected = dataset.to_table(filter=ds.field("o_orderkey") >= cutoff)
    assert rows(selected, "o_orderkey") == expected


def test_replacing_one_file_keeps_history_and_untouched_files(tmp_path):
    original = stage(tmp_path, parts=3)
    commit(tmp_path, [original], expected_version=-1)
    before = deltalake.DeltaTable(tmp_path)
    old_adds = actions(before)
    replacement = stage(tmp_path, parts=3)
    result = commit(tmp_path, [replacement], expected_version=0, replace=[1])
    assert result["version"] == 1
    assert Path(result["metadata_path"]).name == "00000000000000000001.json"

    after = deltalake.DeltaTable(tmp_path)
    assert after.version() == 1
    new_adds = actions(after)
    assert len(new_adds) == 3
    old_paths = {add["path"] for add in old_adds}
    new_paths = {add["path"] for add in new_adds}
    assert len(old_paths & new_paths) == 2 and len(old_paths ^ new_paths) == 2
    assert rows(after.to_pyarrow_table(), "o_orderkey") == rows(source(), "o_orderkey")
    for path in old_paths:
        assert (tmp_path / path).is_file()

    historical = deltalake.DeltaTable(tmp_path, version=0)
    assert {add["path"] for add in actions(historical)} == old_paths
    assert rows(historical.to_pyarrow_table(), "o_orderkey") == rows(source(), "o_orderkey")
    assert len(after.history()) == 2


def test_unspecified_replacement_swaps_every_file(tmp_path):
    commit(tmp_path, [stage(tmp_path, parts=2)], expected_version=-1)
    old = {add["path"] for add in actions(deltalake.DeltaTable(tmp_path))}
    commit(tmp_path, [stage(tmp_path, parts=2)], expected_version=0)
    table = deltalake.DeltaTable(tmp_path)
    assert table.version() == 1
    assert {add["path"] for add in actions(table)}.isdisjoint(old)
    assert rows(table.to_pyarrow_table(), "o_orderkey") == rows(source(), "o_orderkey")
    assert {add["path"] for add in actions(deltalake.DeltaTable(tmp_path, version=0))} == old


def test_vector_columns_round_trip_as_arrays(tmp_path):
    options = {"dimensions": 8}
    receipt = stage(tmp_path, "vectors", "vector_search", sf=0.001, parts=2, options=options)
    commit(tmp_path, [receipt], expected_version=-1)
    table = deltalake.DeltaTable(tmp_path)
    expected = source("vectors", "vector_search", 0.001, options=options)
    key = expected.column_names[0]
    actual = table.to_pyarrow_table()
    assert actual.num_rows == expected.num_rows
    assert rows(actual, key) == rows(expected, key)
    assert all(len(row["embedding"]) == 8 for row in actual.to_pylist())
    adds = actions(table)
    assert sum(add["num_records"] for add in adds) == expected.num_rows
    assert all(add.get("null_count.embedding") is None for add in adds)
