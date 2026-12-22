import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import benchbox_datagen as bd
import pyarrow.parquet as pq
import pytest


@pytest.fixture(params=["delta", "iceberg"])
def fmt(request):
    return request.param


def stage(root, fmt, **kwargs):
    return bd.stage_table("tpch", "orders", 0.001, root, format=fmt, parts=3, **kwargs)


def commit(root, *receipts, expected=-1, replace=None):
    return json.loads(bd.commit_table(root, receipts, expected_version=expected, replace=replace))


def paths(root, receipt):
    data = json.loads(receipt)
    return [root / data["directory"] / f["name"] for f in data["files"]]


def test_publication_without_any_parquet_access(tmp_path, fmt):
    records = [stage(tmp_path, fmt, part=i) for i in (3, 1, 2)]
    files = [paths(tmp_path, receipt)[0] for receipt in records]
    stamps = [path.stat().st_mtime_ns for path in files]
    if os.name != "nt" and os.geteuid() != 0:
        for path in files:
            path.chmod(0)
            with pytest.raises(PermissionError):
                path.open("rb")
    try:
        v0 = commit(tmp_path, *records)
        assert v0["version"] == 0 and Path(v0["metadata_path"]).is_file()
        assert [tmp_path / f["path"] for f in v0["files"]] == [files[1], files[2], files[0]]
        assert commit(tmp_path, *reversed(records)) == v0
        assert [path.stat().st_mtime_ns for path in files] == stamps
    finally:
        for path in files:
            path.chmod(0o600)
    for f in v0["files"]:
        path = tmp_path / f["path"]
        assert hashlib.sha256(path.read_bytes()).hexdigest() == f["sha256"]
        metadata = pq.read_metadata(path)
        offsets = []
        for i in range(metadata.num_row_groups):
            col = metadata.row_group(i).column(0)
            offsets.append(col.dictionary_page_offset or col.data_page_offset)
        assert f["metrics"]["offsets"] == offsets
        assert f["rows"] == metadata.num_rows


def test_incomplete_duplicate_foreign_and_mixed_receipts_are_refused(tmp_path, fmt):
    root = tmp_path / "table"
    a, b, c = (stage(root, fmt, part=k) for k in range(1, 4))
    other = stage(tmp_path / "other", fmt, part=3)
    modified = json.loads(c)
    modified["directory"] = "../other"
    mixed = stage(root, fmt, part=3, compression="zstd")
    forged = json.loads(c)
    forged["contract"]["schema"]["fields"][0]["name"] = "wrong"
    for batch in [[], [a, b], [a, b, b], [a, b, other], [a, b, json.dumps(modified)], [a, b, mixed], [a, b, json.dumps(forged)]]:
        with pytest.raises(ValueError):
            commit(root, *batch)
    paths(root, b)[0].unlink()
    with pytest.raises(OSError):
        commit(root, a, b, c)
    assert not (root / "metadata").exists() and not (root / "_delta_log").exists()


def test_path_substitution_and_same_size_damage_are_refused(tmp_path, fmt):
    record = stage(tmp_path, fmt)
    file = paths(tmp_path, record)[0]
    stamp = file.stat()
    os.utime(file, ns=(stamp.st_atime_ns, stamp.st_mtime_ns - 10_000_000_000))
    with pytest.raises(ValueError, match="stale"):
        commit(tmp_path, record)
    other = file.with_suffix(".replaced")
    file.rename(other)
    try:
        file.symlink_to(other)
    except OSError as exc:
        pytest.skip(f"symlinks unavailable: {exc}")
    with pytest.raises(ValueError):
        commit(tmp_path, record)


def test_concurrent_commit_has_one_winner_and_stale_repair_cannot_overwrite(tmp_path, fmt):
    left, right = [stage(tmp_path, fmt) for _ in range(2)]
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(commit, tmp_path, receipt) for receipt in (left, right)]
    (winner,) = [f.result() for f in futures if not f.exception()]
    (error,) = [f.exception() for f in futures if f.exception()]
    assert isinstance(error, ValueError) and "stale" in str(error)
    assert winner["version"] == 0
    old = [tmp_path / f["path"] for f in winner["files"]]
    stamps = [p.stat().st_mtime_ns for p in old]
    replacement = stage(tmp_path, fmt)
    for bad in ([], [0], [4], [1, 1]):
        with pytest.raises(ValueError):
            commit(tmp_path, replacement, expected=0, replace=bad)
    old[1].unlink()
    with pytest.raises(OSError):
        commit(tmp_path, replacement, expected=0, replace=[3])
    current = commit(tmp_path, replacement, expected=0, replace=[2])
    assert current["version"] == 1
    assert [tmp_path / f["path"] for f in current["files"]] == [old[0], paths(tmp_path, replacement)[1], old[2]]
    assert [old[i].stat().st_mtime_ns for i in (0, 2)] == [stamps[0], stamps[2]]
    with pytest.raises(ValueError, match="stale"):
        commit(tmp_path, stage(tmp_path, fmt), expected=0)
    assert commit(tmp_path, replacement, expected=0, replace=[2]) == current


def test_retry_finishes_prepared_version_and_detects_external_metadata(tmp_path, fmt):
    receipt = stage(tmp_path, fmt)
    state = commit(tmp_path, receipt)
    path = Path(state["metadata_path"])
    raw = path.read_bytes()
    path.unlink()
    with pytest.raises(ValueError, match="incomplete"):
        commit(tmp_path, stage(tmp_path, fmt), expected=0)
    assert commit(tmp_path, receipt) == state
    assert path.read_bytes() == raw
    path.write_bytes(raw + b" ")
    with pytest.raises(ValueError, match="corrupt"):
        commit(tmp_path, receipt)


@pytest.mark.parametrize("name", ["orders#fragment", "orders?query", "orders\ttable"])
def test_reject_ambiguous_location_before_staging(tmp_path, fmt, name):
    with pytest.raises(ValueError, match="local table directory"):
        stage(tmp_path / name, fmt)
    assert not list(tmp_path.iterdir())


def test_new_table_never_adopts_an_external_log(tmp_path, fmt):
    receipt = stage(tmp_path, fmt)
    log = tmp_path / ("_delta_log/00000000000000000000.json" if fmt == "delta" else "metadata/v1.metadata.json")
    log.parent.mkdir()
    log.write_bytes(b"foreign")
    with pytest.raises(ValueError, match="foreign"):
        commit(tmp_path, receipt)
    assert log.read_bytes() == b"foreign"


@pytest.mark.parametrize("method", ["zorder", "hilbert"])
def test_curve_output_is_not_advertised_as_a_lexicographic_sort(tmp_path, fmt, method):
    layout = {"orders": {"clustering": {"method": method, "columns": ["o_custkey", "o_orderdate"]}}}
    rec = stage(tmp_path, fmt, layout=layout)
    data = json.loads(rec)
    published = commit(tmp_path, rec)
    assert [f["sha256"] for f in published["files"]] == [f["sha256"] for f in data["files"]]
    if fmt == "iceberg":
        metadata = json.loads(Path(published["metadata_path"]).read_bytes())
        assert metadata["default-sort-order-id"] == 0
