import hashlib
import json
from pathlib import Path

import pytest

import benchbox_datagen

DATA = Path(__file__).parent / "data"
REPORT = "digen_report.txt"


def golden(scale):
    return json.loads((DATA / "tpcdi_digen_sha256.json").read_text())["scale_factors"][scale]


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def test_source_files_match_the_committed_digen_hashes_at_scale_factor_three(tmp_path):
    expected = golden("3")
    stats = benchbox_datagen.write_source_files("tpcdi", 3, tmp_path, threads=2)
    written = {Path(stat.path).relative_to(tmp_path).as_posix(): stat for stat in stats}
    assert sorted(written) == sorted(expected)
    for name, stat in written.items():
        path = tmp_path / name
        assert stat.bytes == path.stat().st_size, name
        if name == REPORT:
            continue
        assert stat.rows == expected[name]["rows"], name
        assert sha256(path) == expected[name]["sha256"], name


def test_row_counts_list_every_file_with_its_line_count():
    counts = benchbox_datagen.row_counts("tpcdi", 3, threads=2)
    expected = golden("3")
    assert sorted(counts) == sorted(expected)
    assert {name: rows for name, rows in counts.items() if name != REPORT} == {
        name: entry["rows"] for name, entry in expected.items() if name != REPORT
    }


@pytest.mark.parametrize("scale", [0, -3, float("nan"), float("inf")])
def test_non_positive_and_non_finite_scale_factors_are_rejected(scale, tmp_path):
    with pytest.raises(ValueError, match="scale factor must be a positive finite number"):
        benchbox_datagen.row_counts("tpcdi", scale)
    with pytest.raises(ValueError, match="scale factor must be a positive finite number"):
        benchbox_datagen.write_source_files("tpcdi", scale, tmp_path)


@pytest.mark.parametrize("scale", [1, 2, 2.5, 3.5, 4294967296])
def test_scale_factors_must_be_whole_numbers_of_at_least_three(scale, tmp_path):
    with pytest.raises(ValueError, match="whole numbers of at least 3"):
        benchbox_datagen.row_counts("tpcdi", scale)
    with pytest.raises(ValueError, match="whole numbers of at least 3"):
        benchbox_datagen.write_source_files("tpcdi", scale, tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_threads_must_be_positive(tmp_path):
    with pytest.raises(ValueError, match="threads must be at least 1"):
        benchbox_datagen.write_source_files("tpcdi", 3, tmp_path, threads=0)
    with pytest.raises(ValueError, match="threads must be at least 1"):
        benchbox_datagen.row_counts("tpcdi", 3, threads=0)


def test_other_benchmarks_have_no_source_files(tmp_path):
    with pytest.raises(ValueError, match="has no source files"):
        benchbox_datagen.write_source_files("tpch", 1, tmp_path)
    with pytest.raises(ValueError, match="has no source files"):
        benchbox_datagen.write_source_files("tpcx", 1, tmp_path)


def test_tpcdi_is_not_a_table_benchmark():
    for call in (
        lambda: benchbox_datagen.table_names("tpcdi"),
        lambda: benchbox_datagen.generate_table("tpcdi", "trade", 3),
    ):
        with pytest.raises(ValueError, match="generated as source files"):
            call()


def test_parts_are_reported_under_their_logical_table(tmp_path):
    stats = benchbox_datagen.write_source_files("tpcdi", 3, tmp_path, parts=2)
    trade = [s for s in stats if s.table == "Trade"]
    assert [Path(s.path).relative_to(tmp_path).as_posix() for s in trade][:2] == [
        "Batch1/Trade_00.txt",
        "Batch1/Trade_01.txt",
    ]
    assert sum(s.rows for s in trade[:2]) == golden("3")["Batch1/Trade.txt"]["rows"]
    with pytest.raises(OSError, match="empty output directory"):
        benchbox_datagen.write_source_files("tpcdi", 3, tmp_path, parts=2)
