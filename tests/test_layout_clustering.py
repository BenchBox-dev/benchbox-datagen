import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd


def _sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _row_group_overlap(path, col_idx):
    meta = pq.read_metadata(path)
    ranges = []
    for i in range(meta.num_row_groups):
        stats = meta.row_group(i).column(col_idx).statistics
        if stats is not None and stats.has_min_max:
            ranges.append((stats.min, stats.max))
    if len(ranges) <= 1:
        return 0
    overlaps = 0
    for i in range(len(ranges)):
        for j in range(i + 1, len(ranges)):
            if ranges[i][0] <= ranges[j][1] and ranges[j][0] <= ranges[i][1]:
                overlaps += 1
    return overlaps


@pytest.mark.parametrize("method", ["zorder", "hilbert"])
def test_clustering_multiset_parity_and_thread_determinism(tmp_path, method):
    layout = {
        "lineitem": {
            "clustering": {"method": method, "columns": ["l_shipdate", "l_partkey"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "plain", tables=["lineitem"])
    (t1,) = bd.write_tables("tpch", 0.01, tmp_path / "t1", threads=1, tables=["lineitem"], layout=layout)
    (t4,) = bd.write_tables("tpch", 0.01, tmp_path / "t4", threads=4, tables=["lineitem"], layout=layout)

    assert _sha256(t1.path) == _sha256(t4.path)
    assert t1.rows == plain.rows == 60_175

    plain_tbl = pq.read_table(plain.path).sort_by([("l_orderkey", "ascending"), ("l_linenumber", "ascending")])
    clust_tbl = pq.read_table(t1.path).sort_by([("l_orderkey", "ascending"), ("l_linenumber", "ascending")])
    assert clust_tbl.equals(plain_tbl)

    meta = pq.read_metadata(t1.path).metadata
    spec = json.loads(meta[b"benchbox.layout_spec"].decode())
    assert spec["clustering"]["method"] == method
    assert spec["clustering"]["columns"] == ["l_shipdate", "l_partkey"]
    assert spec["clustering"]["bits_per_column"] == 64


@pytest.mark.parametrize("method", ["zorder", "hilbert"])
def test_clustering_reduces_row_group_overlap_on_lineitem(tmp_path, method):
    plain_layout = {"lineitem": {"parquet": {"row_group_rows": 5000}}}
    clust_layout = {
        "lineitem": {
            "clustering": {"method": method, "columns": ["l_shipdate", "l_partkey"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    (plain,) = bd.write_tables("tpch", 0.02, tmp_path / "plain", tables=["lineitem"], layout=plain_layout)
    (clust,) = bd.write_tables("tpch", 0.02, tmp_path / "clust", tables=["lineitem"], layout=clust_layout)

    schema = pq.read_schema(plain.path)
    shipdate_idx = schema.get_field_index("l_shipdate")
    partkey_idx = schema.get_field_index("l_partkey")

    plain_overlap = _row_group_overlap(plain.path, shipdate_idx) + _row_group_overlap(plain.path, partkey_idx)
    clust_overlap = _row_group_overlap(clust.path, shipdate_idx) + _row_group_overlap(clust.path, partkey_idx)
    assert clust_overlap < plain_overlap


def test_clustering_supports_three_columns_with_strings_and_decimals(tmp_path):
    plain_layout = {"lineitem": {"parquet": {"row_group_rows": 5000}}}
    two_col_layout = {
        "lineitem": {
            "clustering": {"method": "hilbert", "columns": ["l_shipdate", "l_extendedprice"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    three_col_layout = {
        "lineitem": {
            "clustering": {"method": "hilbert", "columns": ["l_shipdate", "l_extendedprice", "l_shipmode"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    (plain,) = bd.write_tables("tpch", 0.01, tmp_path / "plain", tables=["lineitem"], layout=plain_layout)
    (two_col,) = bd.write_tables("tpch", 0.01, tmp_path / "two", tables=["lineitem"], layout=two_col_layout)
    (three_col,) = bd.write_tables("tpch", 0.01, tmp_path / "three", tables=["lineitem"], layout=three_col_layout)
    assert three_col.rows == plain.rows == 60_175
    assert _sha256(three_col.path) != _sha256(plain.path)
    assert _sha256(three_col.path) != _sha256(two_col.path)

    schema = pq.read_schema(plain.path)
    price_idx = schema.get_field_index("l_extendedprice")
    shipmode_idx = schema.get_field_index("l_shipmode")
    assert _row_group_overlap(two_col.path, price_idx) < _row_group_overlap(plain.path, price_idx)
    assert _row_group_overlap(three_col.path, price_idx) < _row_group_overlap(plain.path, price_idx)
    assert _row_group_overlap(three_col.path, shipmode_idx) < _row_group_overlap(two_col.path, shipmode_idx)
    assert _row_group_overlap(three_col.path, shipmode_idx) < _row_group_overlap(plain.path, shipmode_idx)


@pytest.mark.parametrize("method", ["zorder", "hilbert"])
def test_clustering_supports_three_columns_with_microsecond_timestamp(tmp_path, method):
    plain_layout = {"disk": {"parquet": {"row_group_rows": 5000}}}
    time_reads_layout = {
        "disk": {
            "clustering": {"method": method, "columns": ["time", "reads_completed"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    host_reads_layout = {
        "disk": {
            "clustering": {"method": method, "columns": ["hostname", "reads_completed"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    three_col_layout = {
        "disk": {
            "clustering": {"method": method, "columns": ["time", "hostname", "reads_completed"]},
            "parquet": {"row_group_rows": 5000},
        }
    }
    (plain,) = bd.write_tables("tsbs_devops", 0.01, tmp_path / "plain", tables=["disk"], layout=plain_layout)
    (time_reads,) = bd.write_tables("tsbs_devops", 0.01, tmp_path / "tr", tables=["disk"], layout=time_reads_layout)
    (host_reads,) = bd.write_tables("tsbs_devops", 0.01, tmp_path / "hr", tables=["disk"], layout=host_reads_layout)
    (three_col,) = bd.write_tables("tsbs_devops", 0.01, tmp_path / "three", tables=["disk"], layout=three_col_layout)
    assert three_col.rows == plain.rows > 0
    assert _sha256(three_col.path) != _sha256(plain.path)
    meta = pq.read_metadata(three_col.path).metadata
    spec = json.loads(meta[b"benchbox.layout_spec"].decode())
    assert spec["clustering"]["bits_per_column"] == 64

    schema = pq.read_schema(plain.path)
    time_idx = schema.get_field_index("time")
    hostname_idx = schema.get_field_index("hostname")
    reads_idx = schema.get_field_index("reads_completed")
    assert _row_group_overlap(three_col.path, time_idx) < _row_group_overlap(plain.path, time_idx)
    assert _row_group_overlap(three_col.path, reads_idx) < _row_group_overlap(plain.path, reads_idx)
    assert _row_group_overlap(host_reads.path, hostname_idx) < _row_group_overlap(time_reads.path, hostname_idx)


def test_clustering_rejects_unsupported_types_and_single_hilbert_column_before_output(tmp_path):
    out_a = tmp_path / "a"
    with pytest.raises(ValueError, match="unsupported type"):
        bd.write_tables(
            "vector_search",
            0.01,
            out_a,
            tables=["vectors"],
            layout={"vectors": {"clustering": {"method": "zorder", "columns": ["id", "embedding"]}}},
        )
    assert not out_a.exists()

    out_b = tmp_path / "b"
    with pytest.raises(ValueError, match="at least 2 columns"):
        bd.write_tables(
            "tpch",
            0.01,
            out_b,
            tables=["orders"],
            layout={"orders": {"clustering": {"method": "hilbert", "columns": ["o_orderkey"]}}},
        )
    assert not out_b.exists()


def test_layout_output_contract_goldens_match_committed_digests(tmp_path):
    goldens = json.loads((Path(__file__).parent / "data/layout_outputs.json").read_text(encoding="utf-8"))
    for benchmark, cases in goldens.items():
        for case_name, spec in cases.items():
            out_dir = tmp_path / f"{benchmark}_{case_name.replace('/', '_')}"
            (stat,) = bd.write_tables(
                benchmark,
                spec["scale_factor"],
                out_dir,
                format=spec["format"],
                tables=[spec["table"]],
                layout=spec["layout"],
            )
            assert _sha256(stat.path) == spec["sha256"], (benchmark, case_name)
