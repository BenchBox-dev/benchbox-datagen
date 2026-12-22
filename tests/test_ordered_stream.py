import os
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd

if TYPE_CHECKING:
    from benchbox_datagen._native import Layout


def _reader(*args, **kwargs):
    return pa.RecordBatchReader.from_stream(bd.generate_table(*args, **kwargs))


def test_partition_prefix_and_stable_order_across_batches():
    args = ("tpch", "lineitem", 0.01)
    plain = _reader(*args).read_all()
    layout = {"LINEITEM": {"partition_by": ["l_returnflag"], "sort": [{"column": "l_shipdate", "direction": "desc"}]}}
    with _reader(*args, layout=layout) as reader:
        batches = list(reader)
    assert max(b.num_rows for b in batches) <= 8192
    expected = plain.sort_by([("l_returnflag", "ascending"), ("l_shipdate", "descending")])
    assert pa.Table.from_batches(batches).equals(expected)


@pytest.mark.parametrize("method", ["hilbert", "zorder"])
def test_stream_and_file_use_the_same_clustering_and_layout_identity(tmp_path, method):
    layout: Layout = {"orders": {"clustering": {"method": method, "columns": ["o_orderdate", "o_custkey"]}}}
    stream = bd.generate_table("tpch", "orders", 0.01, layout=layout)
    (file,) = bd.write_tables("tpch", 0.01, tmp_path, tables=["orders"], layout=layout)
    assert stream.layout_hash is not None and stream.layout_hash == file.layout_hash
    assert pa.RecordBatchReader.from_stream(stream).read_all().equals(pq.read_table(file.path))


@pytest.mark.parametrize("stop_early", [True, False])
def test_external_sort_uses_only_ipc_runs_and_releases_them(tmp_path, monkeypatch, stop_early):
    for name in ("TMPDIR", "TMP", "TEMP"):
        monkeypatch.setenv(name, str(tmp_path))
    args = ("coffeeshop", "order_lines", 0.01)
    options = {"order_time_unit": "us"}
    layout = {"order_lines": {"sort": ["order_time"]}}
    with _reader(*args, layout=layout, options=options) as reader:
        assert reader.schema.field("order_time").type == pa.time64("us")
        assert not list(tmp_path.iterdir())
        first = reader.read_next_batch()
        scratch = [p for p in tmp_path.rglob("*") if p.is_file()]
        assert scratch and all(p.suffix == ".arrow" for p in scratch)
        if not stop_early:
            actual = pa.Table.from_batches([first, *reader])
            expected = _reader(*args, options=options).read_all().sort_by([("order_time", "ascending")])
            assert actual.equals(expected)
    del reader
    assert not list(tmp_path.iterdir())


@pytest.mark.skipif(os.name == "nt", reason="Windows resolves invalid temporary directories through a fallback")
def test_spill_error_reaches_consumer_instead_of_partial_eof(tmp_path, monkeypatch):
    monkeypatch.setenv("TMPDIR", str(tmp_path / "missing"))
    with (
        _reader("coffeeshop", "order_lines", 0.01, layout={"order_lines": {"sort": ["quantity"]}}) as reader,
        pytest.raises((pa.ArrowException, OSError), match="missing"),
    ):
        reader.read_next_batch()


@pytest.mark.parametrize(
    ("layout", "parts", "message"),
    [
        ({"orders": {"sort": ["o_orderkey"]}}, 2, "independent parts"),
        ({"customer": {"sort": ["c_name"]}}, 1, "streamed table"),
        ({"orders": {"sort": ["missing"]}}, 1, "unknown column"),
        ({"orders": {"parquet": {"row_group_rows": 5}}}, 1, "file output"),
        ({"orders": {"partition_by": ["o_custkey"], "hive_partitioning": True}}, 1, "file output"),
    ],
)
def test_invalid_layout_is_refused_before_consumption(layout, parts, message):
    with pytest.raises(ValueError, match=message):
        bd.generate_table("tpch", "orders", 0.01, parts=parts, layout=layout)


def test_plain_stream_and_independent_parts_still_agree():
    args = ("tpch", "orders", 0.01)
    stream = bd.generate_table(*args)
    assert stream.layout_hash is None
    pieces = [_reader(*args, part=i, parts=2, layout={}).read_all() for i in (1, 2)]
    assert pa.concat_tables(pieces).equals(pa.RecordBatchReader.from_stream(stream).read_all())
