import hashlib
import json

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


def test_layout_hash_normalizes_equivalent_specs_and_records_metadata(tmp_path):
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_c = tmp_path / "c"

    spec_a = {
        "ORDERS": {
            "sort": ["O_ORDERDATE"],
            "parquet": {
                "bloom_filters": ["O_CUSTKEY", "o_orderkey"],
                "page_index": True,
            },
        }
    }
    spec_b = {
        "orders": {
            "sort": [{"column": "o_orderdate", "direction": "asc", "nulls": "last"}],
            "parquet": {
                "bloom_filters": ["o_orderkey", "o_custkey"],
                "page_index": True,
            },
        }
    }
    spec_c = {
        "orders": {
            "sort": [{"column": "o_orderdate", "direction": "desc", "nulls": "last"}],
            "parquet": {
                "bloom_filters": ["o_orderkey", "o_custkey"],
                "page_index": True,
            },
        }
    }

    stats_a = bd.write_tables("tpch", 0.01, dir_a, tables=["orders"], layout=spec_a)
    stats_b = bd.write_tables("tpch", 0.01, dir_b, tables=["orders"], layout=spec_b)
    stats_c = bd.write_tables("tpch", 0.01, dir_c, tables=["orders"], layout=spec_c)

    hash_a = stats_a[0].layout_hash
    hash_b = stats_b[0].layout_hash
    hash_c = stats_c[0].layout_hash

    assert hash_a is not None
    assert len(hash_a) == 64
    assert hash_a == hash_b
    assert hash_a != hash_c

    meta = pq.read_metadata(dir_a / "orders.parquet").metadata
    assert meta is not None
    assert meta[b"benchbox.layout_hash"].decode() == hash_a
    assert hashlib.sha256(meta[b"benchbox.layout_spec"]).hexdigest() == hash_a
    recorded_spec = json.loads(meta[b"benchbox.layout_spec"].decode())
    assert recorded_spec["version"] == 1
    assert recorded_spec["sort"] == [{"column": "o_orderdate", "direction": "asc", "nulls": "last"}]
    assert recorded_spec["parquet"]["bloom_filters"] == ["o_custkey", "o_orderkey"]
