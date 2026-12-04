import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen

DATA = Path(__file__).parent / "data"
TABLES = ["airlines", "airports", "flights"]


def sha256(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def test_table_names_and_row_counts():
    assert benchbox_datagen.table_names("flightdata") == TABLES
    assert benchbox_datagen.row_counts("flightdata", 0.01) == {
        "airlines": 25,
        "airports": 50,
        "flights": 608_564,
    }
    assert benchbox_datagen.row_counts("flightdata", 0.05)["flights"] == 1_205_852
    assert benchbox_datagen.row_counts("flightdata", 1.0)["flights"] == 25_041_841
    assert benchbox_datagen.row_counts("flightdata", 100.0) == benchbox_datagen.row_counts("flightdata", 10.0)


def test_stream_and_parquet_schemas_equal_the_benchbox_converter_schemas(tmp_path):
    expected = json.loads((DATA / "flightdata_arrow_schemas.json").read_text())
    assert sorted(expected) == sorted(TABLES)
    for table in TABLES:
        schema = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("flightdata", table, 0.01)).schema
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[table], table
    for stat in benchbox_datagen.write_tables("flightdata", 0.01, tmp_path, format="parquet"):
        schema = pq.read_schema(stat.path)
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[stat.table]


def test_key_ranges_cover_the_flight_ids():
    ranges = benchbox_datagen.key_ranges("flightdata", 0.01)
    rows = benchbox_datagen.row_counts("flightdata", 0.01)
    assert ranges == {"flights": {"flight_id": (1, rows["flights"])}}
    for table, count in rows.items():
        batches = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("flightdata", table, 0.01))
        assert batches.read_all().num_rows == count


def test_delimited_files_are_csv_with_a_header_named_as_the_legacy_files(tmp_path):
    benchbox_datagen.write_tables("flightdata", 0.01, tmp_path, format="tbl")
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(f"{table}.csv" for table in TABLES)
    assert (tmp_path / "airlines.csv").read_text().splitlines()[:2] == ["code,name", "AA,American Airlines"]
    assert (tmp_path / "airports.csv").read_text().splitlines()[:2] == [
        "code,name,city,state,latitude,longitude",
        "ATL,Hartsfield-Jackson Atlanta International,Atlanta,GA,33.6407,-84.4277",
    ]
    flights = (tmp_path / "flights.csv").read_text().splitlines()
    assert flights[0].startswith("flight_id,flight_date,year,month,day_of_month,day_of_week,reporting_airline,")
    assert len(flights) == benchbox_datagen.row_counts("flightdata", 0.01)["flights"] + 1
    fields = flights[1].split(",")
    assert len(fields) == 28 and fields[0] == "1" and fields[1].startswith("2024-12-")


def test_cancelled_flights_carry_nulls_and_the_window_runs_newest_first():
    table = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("flightdata", "flights", 0.05)).read_all()
    cancelled = table.column("cancelled").to_pylist()
    for name in ("dep_time", "arr_delay", "carrier_delay"):
        values = table.column(name).to_pylist()
        assert all(value is None for value, flag in zip(values, cancelled) if flag == 1)
    codes = table.column("cancellation_code").to_pylist()
    assert all((code is not None) == (flag == 1) for code, flag in zip(codes, cancelled))
    months = []
    for year, month in zip(table.column("year").to_pylist(), table.column("month").to_pylist()):
        if not months or months[-1] != (year, month):
            months.append((year, month))
    assert months == [(2024, 12), (2024, 11)]


def test_seed_defaults_to_42_and_changes_the_flights_but_not_the_reference_tables(tmp_path):
    def files(seed):
        directory = tmp_path / str(seed)
        benchbox_datagen.write_tables("flightdata", 0.01, directory, format="tbl", seed=seed)
        return {table: sha256(str(directory / f"{table}.csv")) for table in TABLES}

    default, explicit, other = files(None), files(42), files(43)
    assert default == explicit
    assert other["airlines"] == default["airlines"] and other["airports"] == default["airports"]
    assert other["flights"] != default["flights"]


def test_files_do_not_depend_on_threads(tmp_path):
    for fmt in ("tbl", "parquet"):
        hashes = []
        for threads in (1, 4, None):
            directory = tmp_path / f"{fmt}-{threads}"
            stats = benchbox_datagen.write_tables("flightdata", 0.01, directory, format=fmt, threads=threads)
            hashes.append([sha256(stat.path) for stat in stats])
        assert hashes[0] == hashes[1] == hashes[2]


def test_table_scales_equal_row_counts():
    scales = benchbox_datagen.table_scales("flightdata", 0.01)
    for table, rows in benchbox_datagen.row_counts("flightdata", 0.01).items():
        assert scales[table] == {"id_count": rows, "source_rows": rows}


def test_refresh_sets_are_not_available(tmp_path):
    with pytest.raises(ValueError, match="no refresh sets"):
        benchbox_datagen.write_refresh("flightdata", 0.01, tmp_path)
