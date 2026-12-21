import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd


def _sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize(
    ("benchmark", "table", "sort_col"),
    [
        ("tpch", "orders", "o_orderdate"),
        ("tpch", "lineitem", "l_shipdate"),
        ("tpcds", "call_center", "cc_name"),
        ("tpcds", "customer_address", "ca_gmt_offset"),
        ("ssb", "customer", "c_city"),
        ("h2odb", "trips", "vendor_id"),
        ("coffeeshop", "dim_locations", "location_id"),
        ("amplab", "rankings", "pageRank"),
        ("clickbench", "hits", "HasGCLID"),
        ("flightdata", "airlines", "code"),
        ("joinorder_synthetic", "kind_type", "id"),
        ("nyctaxi", "taxi_zones", "location_id"),
        ("tpch_skew", "orders", "o_orderdate"),
        ("tsbs_devops", "tags", "hostname"),
        ("vector_search", "vectors", "category"),
    ],
)
def test_sorted_parquet_matches_unsorted_table_sorted_by_key(tmp_path, benchmark, table, sort_col):
    unsorted_dir = tmp_path / "unsorted"
    sorted_dir = tmp_path / "sorted"

    bd.write_tables(benchmark, 0.01, unsorted_dir, tables=[table])
    stats = bd.write_tables(
        benchmark,
        0.01,
        sorted_dir,
        tables=[table],
        layout={table: {"sort": [{"column": sort_col, "direction": "desc", "nulls": "last"}]}},
    )

    assert len(stats) == 1
    assert stats[0].layout_hash is not None

    unsorted = pq.read_table(unsorted_dir / f"{table}.parquet")
    order = pc.sort_indices(unsorted, sort_keys=[(sort_col, "descending")])
    expected = unsorted.take(order)
    actual = pq.read_table(sorted_dir / f"{table}.parquet")

    assert expected.num_rows > 0
    assert actual.equals(expected)

    (plain,) = bd.write_tables(benchmark, 0.01, tmp_path / "text", tables=[table], format="tbl")
    (ordered,) = bd.write_tables(
        benchmark, 0.01, tmp_path / "ordered", tables=[table], format="tbl",
        layout={table: {"sort": [{"column": sort_col, "direction": "desc"}]}},
    )
    lines = Path(plain.path).read_bytes().splitlines(keepends=True)
    header = len(lines) - unsorted.num_rows
    assert header in (0, 1)
    assert Path(ordered.path).read_bytes() == b"".join(lines[:header] + [lines[header + i] for i in order.to_pylist()])

    meta = pq.read_metadata(sorted_dir / f"{table}.parquet")
    if meta.num_row_groups > 0:
        sorting_cols = meta.row_group(0).sorting_columns
        assert sorting_cols is not None
        assert len(sorting_cols) == 1
        assert sorting_cols[0].descending is True
        assert sorting_cols[0].nulls_first is False


def test_generation_order_keys_preserve_order_and_record_sorting_metadata(tmp_path):
    unsorted_dir = tmp_path / "unsorted"
    sorted_dir = tmp_path / "sorted"

    bd.write_tables("tpch", 0.01, unsorted_dir, tables=["orders"])
    bd.write_tables(
        "tpch",
        0.01,
        sorted_dir,
        tables=["orders"],
        layout={"orders": {"sort": ["o_orderkey"]}},
    )

    unsorted = pq.read_table(unsorted_dir / "orders.parquet")
    actual = pq.read_table(sorted_dir / "orders.parquet")
    assert actual.equals(unsorted)

    meta = pq.read_metadata(sorted_dir / "orders.parquet")
    sorting_cols = meta.row_group(0).sorting_columns
    assert sorting_cols is not None
    assert len(sorting_cols) == 1
    assert sorting_cols[0].column_index == 0
    assert sorting_cols[0].descending is False


def test_sorted_output_is_deterministic_across_thread_counts(tmp_path):
    layout = {"orders": {"sort": [{"column": "o_orderdate", "direction": "asc"}, "o_custkey"]}}
    digests = []
    for label, threads in [("t1", 1), ("t4", 4), ("default", None)]:
        out_dir = tmp_path / label
        bd.write_tables("tpch", 0.01, out_dir, tables=["orders"], threads=threads, layout=layout)
        digests.append(_sha256(out_dir / "orders.parquet"))
        spill_leftovers = [p for p in out_dir.iterdir() if p.name.startswith(".benchbox-sort-")]
        assert spill_leftovers == []

    assert digests[0] == digests[1] == digests[2]


def test_sorted_delimited_output_matches_sorted_parquet(tmp_path):
    tbl_dir = tmp_path / "tbl"
    pq_dir = tmp_path / "pq"
    layout = {"orders": {"sort": ["o_orderdate", "o_orderkey"]}}

    bd.write_tables("tpch", 0.01, tbl_dir, format="tbl", tables=["orders"], layout=layout)
    bd.write_tables("tpch", 0.01, pq_dir, format="parquet", tables=["orders"], layout=layout)

    lines = (tbl_dir / "orders.tbl").read_text(encoding="utf-8").splitlines()
    orderkeys_from_tbl = [int(line.split("|")[0]) for line in lines]
    orderkeys_from_pq = pq.read_table(pq_dir / "orders.parquet").column("o_orderkey").to_pylist()
    assert orderkeys_from_tbl == orderkeys_from_pq

    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "plain", format="tbl", tables=["orders"])
    assert sorted(lines) == sorted(Path(plain.path).read_text(encoding="utf-8").splitlines())


def test_partsupp_supplier_wraparound_requires_a_real_secondary_sort(tmp_path):
    keys = ["ps_partkey", "ps_suppkey"]
    (plain,) = bd.write_tables("tpch", 0.0102, tmp_path / "plain", tables=["partsupp"])
    expected = pq.read_table(plain.path).sort_by([(key, "ascending") for key in keys])
    parts = bd.write_tables(
        "tpch", 0.0102, tmp_path / "sorted", tables=["partsupp"], parts=12, layout={"partsupp": {"sort": keys}}
    )
    assert len(parts) == 12
    assert pa.concat_tables([pq.read_table(part.path) for part in parts]).equals(expected)
    for part in parts:
        metadata = pq.read_metadata(part.path)
        for index in range(metadata.num_row_groups):
            assert [col.column_index for col in metadata.row_group(index).sorting_columns] == [0, 1]


@pytest.mark.parametrize("option", [
    {"sort": ["embedding"]},
    {"partition_by": [{"column": "category", "transform": "bucket(4)"}]},
    {"clustering": {"method": "zorder", "columns": ["id", "category"]}},
    {"parquet": {"bloom_filters": ["id"]}},
])
def test_unimplemented_layout_is_rejected_before_publication(tmp_path, option):
    output = tmp_path / "data"
    with pytest.raises(ValueError):
        bd.write_tables("vector_search", 0.01, output, tables=["vectors"], layout={"vectors": option})
    assert not output.exists()


def test_part_selection_is_refused_with_organized_layout(tmp_path):
    output = tmp_path / "data"
    layout = {"orders": {"sort": ["o_orderdate"]}}
    with pytest.raises(ValueError, match="part selection"):
        bd.write_tables("tpch", 0.01, output, parts=2, part=1, tables=["orders"], layout=layout)
    assert not output.exists()


def test_partition_by_is_rejected_before_publication(tmp_path):
    output = tmp_path / "data"
    layout = {
        "lineitem": {
            "partition_by": ["l_returnflag"],
            "sort": [{"column": "l_shipdate", "direction": "asc"}],
        }
    }
    with pytest.raises(ValueError, match="only sorting and parquet.row_group_rows"):
        bd.write_tables("tpch", 0.01, output, tables=["lineitem"], layout=layout)
    assert not output.exists()


def test_parquet_row_group_rows_override_applies_and_records_metadata(tmp_path):
    layout = {
        "orders": {
            "sort": ["o_orderdate"],
            "parquet": {"row_group_rows": 4000},
        }
    }
    (file,) = bd.write_tables("tpch", 0.01, tmp_path, tables=["orders"], layout=layout)
    meta = pq.read_metadata(file.path)
    sizes = [meta.row_group(i).num_rows for i in range(meta.num_row_groups)]
    assert sizes == [4000, 4000, 4000, 3000]
    assert meta.metadata[b"benchbox.parquet_row_group_rows"] == b"4000"
    assert b"benchbox.parquet_row_group_bytes" not in meta.metadata


def test_parquet_row_group_rows_only_layout_without_sort(tmp_path):
    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "plain", tables=["orders"])
    (rg_only,) = bd.write_tables(
        "tpch",
        0.01,
        tmp_path / "rg_only",
        tables=["orders"],
        layout={"orders": {"parquet": {"row_group_rows": 4000}}},
    )
    assert pq.read_table(rg_only.path).equals(pq.read_table(plain.path))
    meta = pq.read_metadata(rg_only.path)
    sizes = [meta.row_group(i).num_rows for i in range(meta.num_row_groups)]
    assert sizes == [4000, 4000, 4000, 3000]
    assert meta.metadata[b"benchbox.parquet_row_group_rows"] == b"4000"
    assert b"benchbox.parquet_row_group_bytes" not in meta.metadata
