import hashlib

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
        ("tpcds", "call_center", "cc_name"),
        ("ssb", "customer", "c_city"),
        ("h2odb", "trips", "id1"),
        ("coffeeshop", "dim_locations", "location_id"),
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
    expected = unsorted.sort_by([(sort_col, "descending")])
    actual = pq.read_table(sorted_dir / f"{table}.parquet")

    assert actual.num_rows == expected.num_rows
    assert actual.column(sort_col).to_pylist() == expected.column(sort_col).to_pylist()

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

    assert pc.all(pc.equal(pq.read_table(pq_dir / "orders.parquet").column("o_orderkey"), orderkeys_from_tbl)).as_py()
