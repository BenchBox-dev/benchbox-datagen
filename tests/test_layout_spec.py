import hashlib

import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd


def _sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_empty_and_absent_layout_are_byte_identical(tmp_path):
    dir_absent = tmp_path / "absent"
    dir_empty = tmp_path / "empty"
    dir_empty_table = tmp_path / "empty_table"

    stats_absent = bd.write_tables("tpch", 0.01, dir_absent, tables=["nation"])
    stats_empty = bd.write_tables("tpch", 0.01, dir_empty, tables=["nation"], layout={})
    stats_empty_table = bd.write_tables("tpch", 0.01, dir_empty_table, tables=["nation"], layout={"nation": {}})

    assert stats_absent[0].layout_hash is None
    assert stats_empty[0].layout_hash is None
    assert stats_empty_table[0].layout_hash is None

    digest_absent = _sha256(dir_absent / "nation.parquet")
    assert _sha256(dir_empty / "nation.parquet") == digest_absent
    assert _sha256(dir_empty_table / "nation.parquet") == digest_absent

    meta = pq.read_metadata(dir_absent / "nation.parquet").metadata or {}
    assert b"benchbox.layout_spec" not in meta
    assert b"benchbox.layout_hash" not in meta


@pytest.mark.parametrize(
    "layout",
    [
        {"not_a_table": {"sort": ["n_nationkey"]}},
        {"orders": {}, "ORDERS": {}},
        {"orders": {"srot": None}},
        {"orders": {"sort": ["no_such_column"]}},
        {
            "orders": {
                "sort": ["o_orderdate"],
                "clustering": {"method": "zorder", "columns": ["o_custkey"]},
            }
        },
        {"orders": {"partition_by": ["missing_partition_col"]}},
        {"orders": {"partition_by": [{"column": "o_orderdate", "transform": "bucket(0)"}]}},
        {"orders": {"parquet": {"row_group_rows": 0}}},
        {"orders": {"parquet": {"bloom_filters": ["missing_col"]}}},
    ],
)
def test_invalid_layout_raises_before_creating_output_dir(tmp_path, layout):
    out_dir = tmp_path / "must_not_exist"
    with pytest.raises(ValueError):
        bd.write_tables("tpch", 0.01, out_dir, tables=["orders"], layout=layout)
    assert not out_dir.exists()


@pytest.mark.parametrize(
    "layout",
    [
        {"orders": {"sort": ["o_orderdate"]}},
        {"orders": {"clustering": {"method": "zorder", "columns": ["o_custkey"]}}},
        {"orders": {"partition_by": ["o_orderstatus"]}},
        {"orders": {"parquet": {"page_index": True}}},
    ],
)
def test_unapplied_layout_requests_are_refused_without_writing(tmp_path, layout):
    out_dir = tmp_path / "must_not_exist"
    with pytest.raises(ValueError):
        bd.write_tables("tpch", 0.01, out_dir, tables=["orders"], layout=layout)
    assert not out_dir.exists()


def test_layout_for_unselected_table_is_refused(tmp_path):
    out_dir = tmp_path / "must_not_exist"
    with pytest.raises(ValueError, match="not being written"):
        bd.write_tables("tpch", 0.01, out_dir, tables=["lineitem"], layout={"orders": {"sort": ["o_orderdate"]}})
    assert not out_dir.exists()
