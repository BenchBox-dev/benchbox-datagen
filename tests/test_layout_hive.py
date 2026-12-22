import hashlib
import math
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd


def _sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _sorted_table(table: pa.Table, keys: list[str]) -> pa.Table:
    return table.sort_by([(k, "ascending") for k in keys])


def test_hive_identity_partitioning_drops_columns_and_roundtrips_via_arrow(tmp_path):
    plain_dir = tmp_path / "plain"
    hive_dir = tmp_path / "hive"
    (plain,) = bd.write_tables("tpch", 0.01, plain_dir, tables=["lineitem"])
    stats = bd.write_tables(
        "tpch",
        0.01,
        hive_dir,
        tables=["lineitem"],
        layout={
            "lineitem": {
                "partition_by": ["l_returnflag", "l_linestatus"],
                "sort": ["l_shipdate", "l_orderkey"],
                "hive_partitioning": True,
            }
        },
    )

    assert len(stats) == 4
    assert sum(s.rows for s in stats) == plain.rows

    for stat in stats:
        schema = pq.read_schema(stat.path)
        assert "l_returnflag" not in schema.names
        assert "l_linestatus" not in schema.names

    dataset = ds.dataset(hive_dir / "lineitem", format="parquet", partitioning="hive")
    roundtrip = dataset.to_table()
    plain_tbl = pq.read_table(plain.path)
    assert set(roundtrip.column_names) == set(plain_tbl.column_names)
    assert len(roundtrip.column_names) == len(plain_tbl.column_names)

    roundtrip = roundtrip.select(plain_tbl.column_names)
    roundtrip = roundtrip.cast(plain_tbl.schema)
    assert _sorted_table(roundtrip, ["l_orderkey", "l_linenumber"]).equals(
        _sorted_table(plain_tbl, ["l_orderkey", "l_linenumber"])
    )


def test_hive_keep_partition_columns_option(tmp_path):
    stats = bd.write_tables(
        "tpch",
        0.01,
        tmp_path,
        tables=["lineitem"],
        layout={
            "lineitem": {
                "partition_by": ["l_returnflag"],
                "hive_partitioning": True,
                "drop_partition_columns": False,
            }
        },
    )
    assert len(stats) == 3
    for stat in stats:
        schema = pq.read_schema(stat.path)
        assert "l_returnflag" in schema.names


@pytest.mark.parametrize(
    ("transform", "col", "prefix"),
    [
        ("year", "o_orderdate", "o_orderdate_year="),
        ("month", "o_orderdate", "o_orderdate_month="),
        ("day", "o_orderdate", "o_orderdate_day="),
        ("bucket(4)", "o_custkey", "o_custkey_bucket_4="),
        ("truncate(3)", "o_orderpriority", "o_orderpriority_trunc_3="),
    ],
)
@pytest.mark.parametrize("fmt", ["parquet", "tbl"])
def test_hive_transforms_preserve_all_rows_in_parquet_and_tbl(tmp_path, transform, col, prefix, fmt):
    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "plain", format=fmt, tables=["orders"])
    stats = bd.write_tables(
        "tpch",
        0.01,
        tmp_path / "hive",
        format=fmt,
        tables=["orders"],
        layout={
            "orders": {
                "partition_by": [{"column": col, "transform": transform}],
                "hive_partitioning": True,
            }
        },
    )
    assert len(stats) >= 2
    assert sum(s.rows for s in stats) == plain.rows
    for stat in stats:
        rel = Path(stat.path).relative_to(tmp_path / "hive" / "orders")
        assert rel.parts[0].startswith(prefix)
        if fmt == "parquet":
            assert col in pq.read_schema(stat.path).names


def test_hive_partitioning_is_deterministic_across_threads(tmp_path):
    layout = {
        "orders": {
            "partition_by": [{"column": "o_orderdate", "transform": "year"}, "o_orderstatus"],
            "sort": ["o_custkey"],
            "hive_partitioning": True,
        }
    }
    s1 = bd.write_tables("tpch", 0.01, tmp_path / "t1", threads=1, tables=["orders"], layout=layout)
    s4 = bd.write_tables("tpch", 0.01, tmp_path / "t4", threads=4, tables=["orders"], layout=layout)
    rel1 = [(Path(s.path).relative_to(tmp_path / "t1").as_posix(), s.rows, _sha256(s.path)) for s in s1]
    rel4 = [(Path(s.path).relative_to(tmp_path / "t4").as_posix(), s.rows, _sha256(s.path)) for s in s4]
    assert rel1 == rel4


def test_hive_file_target_n_splits_at_ceil_total_over_n_without_merging_partitions(tmp_path):
    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "plain", tables=["orders"])
    n = 10
    target = math.ceil(plain.rows / n)
    stats = bd.write_tables(
        "tpch",
        0.01,
        tmp_path / "hive",
        parts=n,
        tables=["orders"],
        layout={
            "orders": {
                "partition_by": ["o_orderstatus"],
                "sort": ["o_orderkey"],
                "hive_partitioning": True,
            }
        },
    )
    assert sum(s.rows for s in stats) == plain.rows
    assert len(stats) >= 3
    seen_dirs: list[str] = []
    for stat in stats:
        assert stat.rows <= target
        part_dir = Path(stat.path).parent.name
        if not seen_dirs or seen_dirs[-1] != part_dir:
            seen_dirs.append(part_dir)
    assert seen_dirs == sorted(seen_dirs)
    assert len(seen_dirs) == len(set(seen_dirs)) == 3


def test_hive_high_cardinality_succeeds_with_small_max_open_files(tmp_path):
    stats = bd.write_tables(
        "tpch",
        0.01,
        tmp_path,
        tables=["orders"],
        layout={
            "orders": {
                "partition_by": ["o_orderdate"],
                "hive_partitioning": True,
                "max_open_files": 4,
            }
        },
    )
    assert len(stats) > 100
    assert sum(s.rows for s in stats) == 15_000


@pytest.mark.parametrize("fmt", ["parquet", "tbl"])
def test_max_partitions_stops_early_and_leaves_other_files_alone(tmp_path, fmt):
    kept = tmp_path / "orders" / "kept.txt"
    kept.parent.mkdir()
    kept.write_text("mine")

    def write(limit, out=tmp_path):
        spec = {"partition_by": ["o_orderstatus"], "hive_partitioning": True, **({"max_partitions": limit} if limit else {})}
        return bd.write_tables("tpch", 0.01, out, tables=["orders"], format=fmt, layout={"orders": spec})

    with pytest.raises(ValueError, match="max_partitions=2"):
        write(2)
    assert [p for p in tmp_path.rglob("*") if p != kept.parent] == [kept]
    limited, free = write(3), write(None, tmp_path / "free")
    assert [(s.rows, s.bytes, s.layout_hash) for s in limited] == [(s.rows, s.bytes, s.layout_hash) for s in free]


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_max_partitions_limits_staged_tables(tmp_path, fmt):
    spec = {"partition_by": ["o_orderstatus"]}
    with pytest.raises(ValueError, match="max_partitions=2"):
        bd.stage_table("tpch", "orders", 0.01, tmp_path, format=fmt, layout={"orders": {**spec, "max_partitions": 2}})
    assert not list(tmp_path.rglob("*.parquet"))
    bd.stage_table("tpch", "orders", 0.01, tmp_path, format=fmt, layout={"orders": {**spec, "max_partitions": 3}})


def test_hive_validation_rejects_invalid_specs_before_output(tmp_path):
    for label, spec in [
        ("missing_partition_by", {"hive_partitioning": True}),
        ("drop_without_hive", {"partition_by": ["o_orderstatus"], "drop_partition_columns": False}),
        ("max_open_files_without_hive", {"max_open_files": 4}),
        ("zero_open_files", {"partition_by": ["o_orderstatus"], "hive_partitioning": True, "max_open_files": 0}),
        ("zero_partitions", {"partition_by": ["o_orderstatus"], "hive_partitioning": True, "max_partitions": 0}),
        ("max_partitions_without_keys", {"sort": ["o_orderdate"], "max_partitions": 4}),
        ("year_on_string", {"partition_by": [{"column": "o_orderstatus", "transform": "year"}], "hive_partitioning": True}),
    ]:
        out = tmp_path / label
        with pytest.raises(ValueError):
            bd.write_tables("tpch", 0.01, out, tables=["orders"], layout={"orders": spec})
        assert not out.exists()
