import json
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd

pytest.importorskip("pyiceberg")
from pyiceberg.table import StaticTable  # noqa: E402
from pyiceberg.types import TimeType  # noqa: E402


def stage(root, table="orders", benchmark="tpch", **kwargs):
    return bd.stage_table(benchmark, table, 0.01, root, format="iceberg", **kwargs)


def commit(root, receipts, **kwargs):
    return json.loads(bd.commit_table(root, receipts, **kwargs))


def load(committed):
    return StaticTable.from_metadata(committed["metadata_path"])


def source(table="orders", benchmark="tpch", **kwargs):
    return pa.RecordBatchReader.from_stream(bd.generate_table(benchmark, table, 0.01, **kwargs)).read_all()


def multiset(table):
    return Counter(repr(row) for row in zip(*(table.column(n).to_pylist() for n in sorted(table.column_names)), strict=True))


@pytest.mark.parametrize(
    "table, column", [("trips", "total_amount"), ("green_trips", "ehail_fee"), ("hvfhv_trips", "driver_pay")]
)
def test_nyctaxi_money_is_declared_as_decimal(tmp_path, table, column):
    published = load(commit(tmp_path, [stage(tmp_path, table=table, benchmark="nyctaxi")], expected_version=-1))
    assert str(published.schema().find_field(column).field_type) == "decimal(10, 2)"
    assert multiset(published.scan().to_arrow()) == multiset(source(table, "nyctaxi"))


def receipt_rows(root, receipt, ordinals=None):
    parsed = json.loads(receipt)
    files = parsed["files"]
    if ordinals is not None:
        files = [f for f in files if f["ordinal"] in ordinals]
    return [pq.read_table(root / parsed["directory"] / f["name"]) for f in files]


def test_unpartitioned_table_reads_every_row_and_filters(tmp_path):
    receipt = stage(tmp_path, parts=3)
    table = load(commit(tmp_path, [receipt], expected_version=-1))
    assert table.spec().is_unpartitioned()
    assert table.sort_order().is_unsorted
    scan = table.scan().to_arrow()
    assert multiset(scan) == multiset(source())
    filtered = table.scan(row_filter="o_orderkey < 1000 AND o_orderstatus = 'F'").to_arrow()
    expected = [r for r in source().to_pylist() if r["o_orderkey"] < 1000 and r["o_orderstatus"] == "F"]
    assert sorted(filtered["o_orderkey"].to_pylist()) == sorted(r["o_orderkey"] for r in expected)
    current = table.current_snapshot()
    assert current.snapshot_id == 1
    assert current.summary["total-data-files"] == "3"
    assert current.summary["total-records"] == str(source().num_rows)


def test_paths_keep_literal_spaces_unicode_and_percent_across_snapshots(tmp_path):
    root = tmp_path / "café tables 100% /orders"
    first = commit(root, [stage(root)], expected_version=-1)
    current = commit(root, [stage(root)], expected_version=0)
    for result in (first, current):
        table = load(result)
        assert multiset(table.scan().to_arrow()) == multiset(source())


def test_composite_partitions_prune_and_claim_the_sort(tmp_path):
    layout = {
        "orders": {
            "partition_by": [
                {"column": "o_orderdate", "transform": "year"},
                {"column": "o_custkey", "transform": "bucket(7)"},
                "o_orderstatus",
            ],
            "sort": ["o_orderkey"],
        }
    }
    receipt = stage(tmp_path, layout=layout, parts=4)
    table = load(commit(tmp_path, [receipt], expected_version=-1))
    assert [f.transform.__class__.__name__ for f in table.spec().fields] == [
        "YearTransform",
        "BucketTransform",
        "IdentityTransform",
    ]
    assert [f.field_id for f in table.spec().fields] == [1000, 1001, 1002]
    order = table.sort_order()
    assert [f.source_id for f in order.fields] == [table.schema().find_field("o_orderkey").field_id]
    assert multiset(table.scan().to_arrow()) == multiset(source())
    everything = list(table.scan().plan_files())
    pruned = list(table.scan(row_filter="o_orderstatus = 'F' AND o_orderdate >= '1995-01-01'").plan_files())
    assert 0 < len(pruned) < len(everything)
    assert all(t.file.sort_order_id == order.order_id for t in everything)
    scanned = table.scan(row_filter="o_custkey = 37").to_arrow()
    assert scanned["o_custkey"].to_pylist() == [r["o_custkey"] for r in source().to_pylist() if r["o_custkey"] == 37]


def test_typed_time_partitions_round_trip(tmp_path):
    options = {"order_time_unit": "us"}
    layout = {"order_lines": {"partition_by": [{"column": "order_time", "transform": "bucket(5)"}], "sort": ["order_time"]}}
    receipt = stage(tmp_path, table="order_lines", benchmark="coffeeshop", layout=layout, options=options, parts=3)
    table = load(commit(tmp_path, [receipt], expected_version=-1))
    assert isinstance(table.schema().find_field("order_time").field_type, TimeType)
    data = table.scan().to_arrow()
    assert data.schema.field("order_time").type == pa.time64("us")
    assert multiset(data) == multiset(source("order_lines", "coffeeshop", options=options))
    first = data["order_time"][0].as_py()
    hit = table.scan(row_filter=f"order_time = '{first.isoformat()}'").to_arrow()
    assert hit.num_rows >= 1
    assert all(v == first for v in hit["order_time"].to_pylist())


def test_vector_element_ids_and_values(tmp_path):
    options = {"dimensions": 7}
    rec = bd.stage_table("vector_search", "vectors", 0.0001, tmp_path, format="iceberg", options=options)
    table = load(commit(tmp_path, [rec], expected_version=-1))
    source_stream = bd.generate_table("vector_search", "vectors", 0.0001, options=options)
    expected = pa.RecordBatchReader.from_stream(source_stream).read_all()
    assert multiset(table.scan().to_arrow()) == multiset(expected)
    embedding = table.schema().find_field("embedding")
    assert embedding.field_type.element_id > len(table.schema().fields)


def test_replacement_keeps_history_and_unreplaced_files(tmp_path):
    first = stage(tmp_path, parts=3)
    v0 = commit(tmp_path, [first], expected_version=-1)
    assert v0["version"] == 0
    second = stage(tmp_path, parts=3)
    v1 = commit(tmp_path, [second], expected_version=0, replace=[1])
    assert v1["version"] == 1
    table = load(v1)
    expected = receipt_rows(tmp_path, first, {2, 3}) + receipt_rows(tmp_path, second, {1})
    assert multiset(table.scan().to_arrow()) == multiset(pa.concat_tables(expected))

    metadata = table.metadata
    assert [s.snapshot_id for s in metadata.snapshots] == [1, 2]
    assert metadata.current_snapshot_id == 2
    assert metadata.last_sequence_number == 2
    assert [e.snapshot_id for e in metadata.snapshot_log] == [1, 2]
    assert len(metadata.metadata_log) == 1
    assert metadata.metadata_log[0].metadata_file.endswith("v1.metadata.json")
    latest = table.current_snapshot()
    assert latest.parent_snapshot_id == 1
    assert latest.summary.operation.value == "overwrite"
    assert latest.summary["deleted-data-files"] == "1"
    assert latest.summary["added-data-files"] == "1"
    assert latest.summary["total-data-files"] == "3"

    original = table.scan(snapshot_id=1).to_arrow()
    assert multiset(original) == multiset(source())
    assert table.snapshot_by_id(1).summary.operation.value == "append"
