import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen

DATA = Path(__file__).parent / "data"
TABLES = ["tags", "cpu", "mem", "disk", "net"]


def sha256(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def test_table_names_and_row_counts():
    assert benchbox_datagen.table_names("tsbs_devops") == TABLES
    assert benchbox_datagen.row_counts("tsbs_devops", 0.01) == {
        "tags": 10,
        "cpu": 172_800,
        "mem": 172_800,
        "disk": 345_600,
        "net": 345_600,
    }
    assert benchbox_datagen.row_counts("tsbs_devops", 0.1) == benchbox_datagen.row_counts("tsbs_devops", 0.01)
    assert benchbox_datagen.row_counts("tsbs_devops", 1.0)["tags"] == 100
    assert benchbox_datagen.row_counts("tsbs_devops", 10.0)["disk"] == 34_560_000


def test_stream_and_parquet_schemas_equal_the_benchbox_converter_schemas(tmp_path):
    expected = json.loads((DATA / "tsbs_devops_arrow_schemas.json").read_text())
    assert sorted(expected) == sorted(TABLES)
    for table in TABLES:
        schema = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("tsbs_devops", table, 0.01)).schema
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[table], table
    for stat in benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path, format="parquet"):
        schema = pq.read_schema(stat.path)
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[stat.table]


def test_there_are_no_integer_key_ranges():
    assert benchbox_datagen.key_ranges("tsbs_devops", 0.01) == {}


def test_delimited_files_are_csv_with_a_header_and_two_decimals(tmp_path):
    benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path, format="tbl")
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(f"{table}.csv" for table in TABLES)
    lines = (tmp_path / "cpu.csv").read_text().splitlines()
    assert lines[0].split(",")[:3] == ["time", "hostname", "usage_user"]
    assert len(lines) == 172_801
    fields = lines[1].split(",")
    assert fields[:2] == ["2024-01-01 00:00:00", "host_0"]
    assert all(len(field.split(".")[1]) == 2 for field in fields[2:])


def test_seed_defaults_to_42_and_changes_the_data(tmp_path):
    def disk(seed):
        directory = tmp_path / str(seed)
        benchbox_datagen.write_tables("tsbs_devops", 0.01, directory, format="tbl", seed=seed)
        return sha256(str(directory / "disk.csv"))

    assert disk(None) == disk(42)
    assert disk(43) != disk(42)


def test_files_do_not_depend_on_threads(tmp_path):
    for fmt in ("tbl", "parquet"):
        hashes = []
        for threads in (1, 4, None):
            directory = tmp_path / f"{fmt}-{threads}"
            stats = benchbox_datagen.write_tables("tsbs_devops", 0.01, directory, format=fmt, threads=threads)
            hashes.append([sha256(stat.path) for stat in stats])
        assert hashes[0] == hashes[1] == hashes[2]


def test_table_scales_equal_row_counts():
    scales = benchbox_datagen.table_scales("tsbs_devops", 0.01)
    for table, rows in benchbox_datagen.row_counts("tsbs_devops", 0.01).items():
        assert scales[table] == {"id_count": rows, "source_rows": rows}


def test_refresh_sets_are_not_available(tmp_path):
    with pytest.raises(ValueError, match="no refresh sets"):
        benchbox_datagen.write_refresh("tsbs_devops", 0.01, tmp_path)


SMALL = {"num_hosts": 3, "duration_days": 1, "interval_seconds": 60}


def test_options_set_the_row_counts():
    assert benchbox_datagen.row_counts("tsbs_devops", 0.01, options=SMALL) == {
        "tags": 3,
        "cpu": 3 * 1440,
        "mem": 3 * 1440,
        "disk": 6 * 1440,
        "net": 6 * 1440,
    }
    assert benchbox_datagen.row_counts("tsbs_devops", 0.01, options={"duration_days": 3, "interval_seconds": 1800}) == {
        "tags": 10,
        "cpu": 1440,
        "mem": 1440,
        "disk": 2880,
        "net": 2880,
    }
    assert benchbox_datagen.row_counts("tsbs_devops", 100.0, options={"num_hosts": 7})["tags"] == 7
    assert benchbox_datagen.table_scales("tsbs_devops", 0.01, options=SMALL)["cpu"] == {
        "id_count": 4320,
        "source_rows": 4320,
    }


def test_the_legacy_defaults_given_explicitly_are_the_default_output(tmp_path):
    options = {"duration_days": 2, "interval_seconds": 10}
    default = benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path / "default", format="tbl")
    explicit = benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path / "explicit", format="tbl", options=options)
    assert [sha256(stat.path) for stat in default] == [sha256(stat.path) for stat in explicit]
    ten = benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path / "ten", format="tbl", options={"num_hosts": 10})
    assert [sha256(stat.path) for stat in default] == [sha256(stat.path) for stat in ten]


def test_timestamps_follow_the_interval_and_hosts_follow_num_hosts(tmp_path):
    benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path, format="tbl", options=SMALL)
    lines = (tmp_path / "cpu.csv").read_text().splitlines()
    assert len(lines) == 3 * 1440 + 1
    assert [line.split(",")[0] for line in lines[1:3]] == ["2024-01-01 00:00:00", "2024-01-01 00:01:00"]
    assert lines[-1].split(",")[:2] == ["2024-01-01 23:59:00", "host_2"]
    assert len((tmp_path / "tags.csv").read_text().splitlines()) == 4


def test_non_default_files_do_not_depend_on_threads(tmp_path):
    for fmt in ("tbl", "parquet"):
        hashes = []
        for threads in (1, 4, None):
            directory = tmp_path / f"{fmt}-{threads}"
            stats = benchbox_datagen.write_tables(
                "tsbs_devops", 0.01, directory, format=fmt, threads=threads, options=SMALL
            )
            hashes.append([sha256(stat.path) for stat in stats])
        assert hashes[0] == hashes[1] == hashes[2]


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"num_hosts": 0}, "num_hosts.*at least 1"),
        ({"duration_days": 0}, "duration_days.*between 1 and 36500"),
        ({"duration_days": 36501}, "between 1 and 36500"),
        ({"interval_seconds": 0}, "interval_seconds"),
        ({"duration_days": 1, "interval_seconds": 86401}, "between 1 and the duration in seconds"),
        ({"num_hosts": -1}, "non-negative integer"),
        ({"num_hosts": 2.5}, "non-negative integer"),
        ({"duration_days": "2"}, "non-negative integer"),
        ({"interval_seconds": True}, "got a bool"),
        ({"hosts": 3}, "unknown option"),
        ({"num_hosts": 2**62}, "num_hosts.*row limit"),
    ],
)
def test_invalid_options_are_rejected_before_any_output(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.row_counts("tsbs_devops", 0.01, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.generate_table("tsbs_devops", "cpu", 0.01, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path, format="tbl", options=options)
    assert list(tmp_path.iterdir()) == []


def cpu_lines(directory, options):
    benchbox_datagen.write_tables("tsbs_devops", 0.01, directory, format="tbl", options=options)
    return (directory / "cpu.csv").read_text().splitlines()


@pytest.mark.parametrize(
    "start",
    [
        "2024-03-05T07:08:09.250000",
        "2024-03-05 07:08:09.25",
        "  2024-03-05T07:08:09.250000  ",
        "2024-03-05T07:08:09.250000Z",
        "2024-03-05T07:08:09.250000+05:30",
        datetime(2024, 3, 5, 7, 8, 9, 250000),
        datetime(2024, 3, 5, 7, 8, 9, 250000, tzinfo=timezone.utc),
    ],
)
def test_start_time_accepts_the_legacy_forms_and_keeps_the_wall_clock(tmp_path, start):
    lines = cpu_lines(tmp_path, {**SMALL, "start_time": start})
    assert [line.split(",")[0] for line in lines[1:3]] == ["2024-03-05 07:08:09.250000", "2024-03-05 07:09:09.250000"]
    assert lines[-1].split(",")[:2] == ["2024-03-06 07:07:09.250000", "host_2"]


def test_a_date_only_start_is_midnight_and_the_default_start_is_unchanged(tmp_path):
    midnight = cpu_lines(tmp_path / "date", {**SMALL, "start_time": "2024-01-01"})
    explicit = cpu_lines(tmp_path / "explicit", {**SMALL, "start_time": datetime(2024, 1, 1)})
    default = cpu_lines(tmp_path / "default", SMALL)
    assert midnight == explicit == default
    other = cpu_lines(tmp_path / "other", {**SMALL, "start_time": "2019-02-01"})
    assert other[1].split(",")[0] == "2019-02-01 00:00:00"
    assert [line.split(",")[2:] for line in other[1:]] == [line.split(",")[2:] for line in default[1:]]


def test_the_diurnal_pattern_follows_the_start_hour(tmp_path):
    base = {"num_hosts": 1, "duration_days": 2, "interval_seconds": 3600}
    day = cpu_lines(tmp_path / "day", {**base, "start_time": "2024-01-01T00:00:00"})
    next_day = cpu_lines(tmp_path / "next", {**base, "start_time": "2024-06-01T00:00:00"})
    shifted = cpu_lines(tmp_path / "shifted", {**base, "start_time": "2024-01-01T07:00:00"})
    values = lambda lines: [line.split(",")[2:] for line in lines[1:]]
    assert values(day) == values(next_day)
    assert values(day) != values(shifted)


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("yesterday", "not an ISO 8601"),
        (20240101, "ISO 8601 string or a datetime"),
        (True, "ISO 8601 string or a datetime"),
        ("0001-01-01T00:00:00", None),
        ("9999-12-31T00:00:00", "years 1 to 9999"),
    ],
)
def test_start_time_validation(tmp_path, value, message):
    options = {"num_hosts": 1, "duration_days": 2, "start_time": value}
    if message is None:
        assert benchbox_datagen.row_counts("tsbs_devops", 0.01, options=options)["tags"] == 1
        return
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.row_counts("tsbs_devops", 0.01, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path, format="tbl", options=options)
    assert list(tmp_path.iterdir()) == []


def test_start_time_is_rejected_for_other_benchmarks():
    with pytest.raises(ValueError, match="takes no options"):
        benchbox_datagen.row_counts("tpch", 0.01, options={"start_time": "2024-01-01"})
