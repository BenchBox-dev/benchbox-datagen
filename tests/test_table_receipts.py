import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd

if TYPE_CHECKING:
    from benchbox_datagen._native import Layout


def stage(root, fmt, table="orders", benchmark="tpch", sf=0.01, **kwargs):
    receipt = json.loads(bd.stage_table(benchmark, table, sf, root, format=fmt, **kwargs))
    directory = root / receipt["directory"]
    assert directory.parent == root
    assert json.loads((directory / "receipt.json").read_text()) == receipt
    assert receipt["count"] == len(receipt["files"])
    for file in receipt["files"]:
        path = directory / file["name"]
        assert file["bytes"] == path.stat().st_size
        assert hashlib.sha256(path.read_bytes()).hexdigest() == file["sha256"]
        metadata = pq.read_metadata(path)
        assert file["rows"] == metadata.num_rows
        assert file["metrics"]["groups"] == [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]
    return receipt


def read_files(root, receipt):
    return [pq.read_table(root / receipt["directory"] / f["name"]) for f in receipt["files"]]


def source(table="orders", benchmark="tpch", sf=0.01, **kwargs):
    return pa.RecordBatchReader.from_stream(bd.generate_table(benchmark, table, sf, **kwargs)).read_all()


@pytest.mark.parametrize("fmt", ["iceberg", "delta"])
def test_coordinated_and_independent_files_are_identical(tmp_path, fmt):
    complete = stage(tmp_path, fmt, parts=3)
    with ThreadPoolExecutor(3) as pool:
        workers = list(pool.map(lambda p: stage(tmp_path / "parallel", fmt, parts=3, part=p), [3, 1, 2]))
    for item in workers:
        assert item["contract"] == complete["contract"]
        (file,) = item["files"]
        matching = complete["files"][item["part"] - 1]
        assert file["ordinal"] == matching["ordinal"] == item["part"]
        assert file["name"] == matching["name"] and file["sha256"] == matching["sha256"]
    assert pa.concat_tables(read_files(tmp_path, complete)).to_pylist() == source().to_pylist()
    assert not (tmp_path / "_delta_log").exists() and not (tmp_path / "metadata").exists()


def test_unsplit_table_has_exactly_one_owner(tmp_path):
    workers = [stage(tmp_path, "delta", table="nation", parts=2, part=p) for p in (1, 2)]
    assert all(w["contract"]["whole_table"] for w in workers)
    assert workers[1]["files"] == []
    assert read_files(tmp_path, workers[0])[0].to_pylist() == source("nation").to_pylist()


@pytest.mark.parametrize("fmt", ["iceberg", "delta"])
def test_identity_partition_projection_and_row_cap(tmp_path, fmt):
    layout = {"orders": {"partition_by": ["o_orderstatus"], "sort": ["o_orderdate"], "parquet": {"row_group_rows": 127}}}
    rec = stage(tmp_path, fmt, layout=layout, parts=5, compression="zstd")
    expected = source().sort_by([("o_orderstatus", "ascending"), ("o_orderdate", "ascending")])
    actual = []
    for file, data in zip(rec["files"], read_files(tmp_path, rec), strict=True):
        (status,) = file["partition"]
        assert 0 < data.num_rows <= 3000
        path = tmp_path / rec["directory"] / file["name"]
        assert pq.read_metadata(path).row_group(0).column(0).compression == "ZSTD"
        assert max(file["metrics"]["groups"]) <= 127
        assert ("o_orderstatus" in data.column_names) == (fmt == "iceberg")
        for row in data.to_pylist():
            assert row.setdefault("o_orderstatus", status) == status
            actual.append(row)
    assert actual == expected.to_pylist()


@pytest.mark.parametrize("method", ["zorder", "hilbert"])
def test_clustered_parts_preserve_every_row_and_physical_order(tmp_path, method):
    layout: Layout = {"orders": {"clustering": {"method": method, "columns": ["o_orderdate", "o_custkey"]}}}
    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "files", tables=["orders"], layout=layout)
    rec = stage(tmp_path / "table", "iceberg", layout=layout, parts=7)
    tables = read_files(tmp_path / "table", rec)
    assert [t.num_rows for t in tables] == [2143] * 6 + [2142]
    assert pa.concat_tables(tables).to_pylist() == pq.read_table(plain.path).to_pylist()


def test_iceberg_real_bucket_orders_rows_within_each_partition(tmp_path):
    import importlib.util
    if not importlib.util.find_spec("pyiceberg"):
        pytest.skip("requires the Iceberg reader")
    from pyiceberg.transforms import BucketTransform
    from pyiceberg.types import LongType

    bucket = BucketTransform(7).transform(LongType())
    layout = {"orders": {"partition_by": [{"column": "o_custkey", "transform": "bucket(7)"}], "sort": ["o_orderkey"]}}
    rec = stage(tmp_path, "iceberg", layout=layout, parts=4)
    seen = []
    for f, table in zip(rec["files"], read_files(tmp_path, rec), strict=True):
        (number,) = f["partition"]
        for customer, order in zip(table["o_custkey"].to_pylist(), table["o_orderkey"].to_pylist(), strict=True):
            assert number == bucket(customer)
            seen.append((number, order))
    expected = [(bucket(r["o_custkey"]), r["o_orderkey"]) for r in source().to_pylist()]
    assert seen == sorted(expected)


def test_time_and_spilled_files_are_deterministic(tmp_path):
    kwargs = {"table": "order_lines", "benchmark": "coffeeshop", "sf": 0.01, "parts": 3,
              "layout": {"order_lines": {"sort": ["order_time"]}}, "options": {"order_time_unit": "us"}}
    one, two = [stage(tmp_path, "iceberg", **kwargs, threads=n) for n in (1, 3)]
    assert [f["sha256"] for f in one["files"]] == [f["sha256"] for f in two["files"]]
    assert not list(tmp_path.rglob("*.arrow"))
    data = pa.concat_tables(read_files(tmp_path, one))
    expected = source("order_lines", "coffeeshop", options=kwargs["options"]).sort_by([("order_time", "ascending")])
    assert data.schema.field("order_time").type == pa.time64("us")
    for name in data.column_names:
        assert data[name].equals(expected[name])


@pytest.mark.parametrize("kwargs", [
    {"parts": 2, "part": 2, "layout": {"orders": {"sort": ["o_orderdate"]}}},
    {"parts": 2, "part": 0},
    {"layout": {"orders": {"partition_by": [{"column": "o_orderdate", "transform": "year"}]}}},
    {"table": "order_lines", "benchmark": "coffeeshop", "options": {"order_time_unit": "ms"}},
    {"layout": {"orders": {"hive_partitioning": True, "partition_by": ["o_custkey"]}}},
    {"layout": {"nation": {"sort": ["n_name"]}}},
])
def test_invalid_delta_rejected_before_creating_root(tmp_path, kwargs):
    with pytest.raises(ValueError):
        stage(tmp_path / "absent", "delta", **kwargs)
    assert not (tmp_path / "absent").exists()


def test_missing_generation_parent_rejects_untrusted_links(tmp_path):
    target = tmp_path / "other"
    target.mkdir()
    alias = tmp_path / "link"
    try:
        alias.symlink_to(target, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlinks unavailable: {exc}")
    with pytest.raises(ValueError, match="symlink"):
        stage(alias / "orders", "iceberg")
    assert not list(target.iterdir())


def test_tiny_ordered_tables_never_invent_rows_for_empty_tail_parts(tmp_path):
    rec = stage(tmp_path, "iceberg", table="region", parts=11, layout={"region": {"sort": ["r_name"]}})
    assert [file["rows"] for file in rec["files"]] == [1] * 5
    assert pa.concat_tables(read_files(tmp_path, rec)).to_pylist() == source("region").sort_by([("r_name", "ascending")]).to_pylist()


def test_two_stages_in_one_root_preserve_the_previous_generation(tmp_path):
    first = stage(tmp_path, "delta", table="nation", compression="snappy")
    second = stage(tmp_path, "delta", table="nation", compression="zstd")
    assert first["directory"] != second["directory"]
    assert first["contract"]["compression"] != second["contract"]["compression"]
    original, replacement = [read_files(tmp_path, r)[0] for r in (first, second)]
    assert original.equals(replacement)
    assert first["files"][0]["sha256"] != second["files"][0]["sha256"]


def test_refuse_foreign_directory_and_parent_escape(tmp_path):
    foreign = tmp_path / "foreign.parquet"
    foreign.write_bytes(b"other generation")
    for path in (
        tmp_path,
        tmp_path / "child" / ".." / "target",
        Path("s3://example/output"),
        Path(r"s3:\example\output"),
    ):
        with pytest.raises(ValueError):
            stage(path, "delta")
    assert list(tmp_path.iterdir()) == [foreign]
