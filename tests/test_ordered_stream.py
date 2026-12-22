import os
import subprocess
import sys
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen as bd

if TYPE_CHECKING:
    from benchbox_datagen._native import Layout, TableLayoutSpec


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


@pytest.mark.parametrize("signal_mode", [False, pytest.param(True, marks=pytest.mark.skipif(os.name == "nt", reason="POSIX SIGINT"))])
def test_interrupt_during_first_spill_releases_scratch(tmp_path, signal_mode):
    script = """
import os
from pathlib import Path
import signal
import sys
import threading
import time

import benchbox_datagen as bd
import pyarrow as pa

root = Path(sys.argv[1])
stream = bd.generate_table("coffeeshop", "order_lines", 1, layout={"order_lines": {"sort": ["quantity"]}})
saw_spill = threading.Event()
done = threading.Event()

def interrupt():
    deadline = time.monotonic() + 30
    while not done.wait(0.01) and time.monotonic() < deadline:
        if any(root.glob(".benchbox-sort-*/*.arrow")):
            saw_spill.set()
            if sys.argv[2] == "True":
                os.kill(os.getpid(), signal.SIGINT)
            else:
                stream.cancel()
            return

with pa.RecordBatchReader.from_stream(stream) as reader:
    thread = threading.Thread(target=interrupt)
    thread.start()
    try:
        reader.read_next_batch()
    except (pa.ArrowException, OSError) as exc:
        assert "cancelled" in str(exc), exc
    else:
        raise AssertionError("sort did not stop before the first batch")
    finally:
        done.set()
        thread.join()
    assert saw_spill.is_set()
    assert not list(root.glob(".benchbox-sort-*"))

"""
    env = dict(os.environ, TMPDIR=str(tmp_path), TMP=str(tmp_path), TEMP=str(tmp_path))
    subprocess.run([sys.executable, "-c", script, str(tmp_path), str(signal_mode)], env=env, check=True, timeout=45)


def test_reader_with_gil_held_allows_cancel_during_first_read(tmp_path):
    code = """
import ctypes
import threading
import time
from pathlib import Path
import sys
import benchbox_datagen as bd

class Stream(ctypes.Structure):
    _fields_ = [(name, ctypes.c_void_p) for name in ("schema", "next", "error", "release", "data")]

root = Path(sys.argv[1])
source = bd.generate_table("coffeeshop", "order_lines", 1, layout={"order_lines": {"sort": ["quantity"]}})
capsule = source.__arrow_c_stream__()
pointer = ctypes.pythonapi.PyCapsule_GetPointer
pointer.restype = ctypes.POINTER(Stream)
pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
reader = pointer(capsule, b"arrow_array_stream")
saw_spill = threading.Event()
done = threading.Event()

def stop():
    while not done.wait(0.01):
        if any(root.glob(".benchbox-sort-*/*.arrow")):
            saw_spill.set()
            source.cancel()
            return

worker = threading.Thread(target=stop)
worker.start()
try:
    get_next = ctypes.PYFUNCTYPE(ctypes.c_int, ctypes.POINTER(Stream), ctypes.c_void_p)(reader.contents.next)
    output = (ctypes.c_uint64 * 10)()
    assert get_next(reader, output) != 0
    assert saw_spill.is_set()
    assert not list(root.glob(".benchbox-sort-*"))
finally:
    done.set()
    worker.join()
"""
    env = dict(os.environ, TMPDIR=str(tmp_path), TMP=str(tmp_path), TEMP=str(tmp_path))
    subprocess.run([sys.executable, "-c", code, str(tmp_path)], env=env, check=True, timeout=45)


def test_generation_order_shortcut_honors_cancellation():
    stream = bd.generate_table("tpch", "orders", 0.01, layout={"orders": {"sort": ["o_orderkey"]}})
    with pa.RecordBatchReader.from_stream(stream) as reader:
        stream.cancel()
        with pytest.raises((pa.ArrowException, OSError), match="cancelled"):
            reader.read_next_batch()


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
        assert scratch
        for run in scratch:
            with run.open("rb") as source:
                batch = pa.ipc.open_file(source).get_batch(0)
                assert batch.schema == reader.schema and batch.num_rows > 0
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


@pytest.mark.parametrize("unit", ["ms", "us"])
def test_native_times_are_valid_stream_partition_keys(unit):
    args = ("coffeeshop", "order_lines", 0.001)
    options = {"order_time_unit": unit}
    ordered = _reader(*args, options=options, layout={"order_lines": {"partition_by": ["order_time"]}})
    plain = _reader(*args, options=options).read_all()
    assert ordered.read_all().equals(plain.sort_by([("order_time", "ascending")]))


@pytest.mark.parametrize("transform", ["identity", "truncate(3)"])
def test_stream_partition_keys_keep_empty_strings_distinct_from_null(transform):
    args = ("clickbench", "hits", 0.01)
    key = "ParamCurrency"
    layout = {"hits": {"partition_by": [{"column": key, "transform": transform}]}}
    plain = _reader(*args).read_all()
    values = plain[key].to_pylist()
    assert "" in values and any(values)
    keys = [v[:3] if transform == "truncate(3)" and v is not None else v for v in values]
    indices = sorted(range(len(keys)), key=lambda i: (keys[i] is None, keys[i]))
    assert _reader(*args, layout=layout).read_all().equals(plain.take(indices))


def test_stream_does_not_promise_iceberg_order_using_hive_buckets():
    spec = {"partition_by": [{"column": "o_custkey", "transform": "bucket(4)"}], "sort": ["o_orderdate"]}
    with pytest.raises(ValueError, match="destination-specific hash"):
        _reader("tpch", "orders", 0.01, layout={"orders": spec})


def test_oversized_bucket_count_fails_before_writing(tmp_path):
    spec: TableLayoutSpec = {"partition_by": [{"column": "o_custkey", "transform": "bucket(4294967293)"}]}
    with pytest.raises(ValueError, match="Int32"):
        _reader("tpch", "orders", 0.01, layout={"orders": spec})
    with pytest.raises(ValueError, match="Int32"):
        bd.write_tables("tpch", 0.01, tmp_path / "out", tables=["orders"],
                        layout={"orders": {**spec, "hive_partitioning": True}})
    assert not (tmp_path / "out").exists()


def test_plain_stream_and_independent_parts_still_agree():
    args = ("tpch", "orders", 0.01)
    stream = bd.generate_table(*args)
    assert stream.layout_hash is None
    pieces = [_reader(*args, part=i, parts=2, layout={}).read_all() for i in (1, 2)]
    assert pa.concat_tables(pieces).equals(pa.RecordBatchReader.from_stream(stream).read_all())
