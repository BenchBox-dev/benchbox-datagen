import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.csv
import pyarrow.parquet as pq
import pytest

import benchbox_datagen

DATA = Path(__file__).parent / "data"
TABLES = ["taxi_zones", "trips", "green_trips", "hvfhv_trips", "fhv_trips"]
TRIP_TABLES = TABLES[1:]
MONEY = {
    "trips": "fare_amount extra mta_tax tip_amount tolls_amount improvement_surcharge congestion_surcharge airport_fee total_amount",
    "green_trips": "fare_amount extra mta_tax tip_amount tolls_amount ehail_fee improvement_surcharge congestion_surcharge total_amount",
    "hvfhv_trips": "base_passenger_fare tolls bcf sales_tax congestion_surcharge airport_fee tips driver_pay",
}
MONEY_TYPE = pa.decimal128(10, 2)


def sha256(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def test_table_names_and_row_counts():
    assert benchbox_datagen.table_names("nyctaxi") == TABLES
    assert benchbox_datagen.row_counts("nyctaxi", 0.01) == {
        "taxi_zones": 265,
        "trips": 12_000,
        "green_trips": 2_400,
        "hvfhv_trips": 27_500,
        "fhv_trips": 1_200,
    }
    assert benchbox_datagen.row_counts("nyctaxi", 1.0)["trips"] == 1_200_000
    assert benchbox_datagen.row_counts("nyctaxi", 10.0)["hvfhv_trips"] == 27_500_000
    assert benchbox_datagen.row_counts("nyctaxi", 1e6) == benchbox_datagen.row_counts("nyctaxi", 10.0)
    assert benchbox_datagen.row_counts("nyctaxi", 1e-9)["trips"] == 1_200


def test_stream_and_parquet_schemas_equal_the_benchbox_converter_schemas(tmp_path):
    expected = json.loads((DATA / "nyctaxi_arrow_schemas.json").read_text())
    assert sorted(expected) == sorted(TABLES)
    for table in TABLES:
        schema = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("nyctaxi", table, 0.01)).schema
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[table], table
    for stat in benchbox_datagen.write_tables("nyctaxi", 0.01, tmp_path, format="parquet"):
        schema = pq.read_schema(stat.path)
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[stat.table]


@pytest.mark.parametrize("arrangement", ["plain", "sorted", "partitioned"])
def test_parquet_money_is_decimal_and_equals_the_csv_cents(tmp_path, arrangement):
    layout = text_layout = None
    if arrangement == "sorted":
        layout = text_layout = {
            table: {"sort": [{"column": columns.split()[0], "direction": "desc"}]} for table, columns in MONEY.items()
        }
    elif arrangement == "partitioned":
        keys = {"trips": "payment_type", "green_trips": "vendor_id", "hvfhv_trips": "hvfhs_license_num"}
        layout = {table: {"partition_by": [key], "hive_partitioning": True} for table, key in keys.items()}
    parquet = benchbox_datagen.write_tables(
        "nyctaxi", 0.01, tmp_path / "parquet", tables=list(MONEY), format="parquet", layout=layout
    )
    text = benchbox_datagen.write_tables(
        "nyctaxi", 0.01, tmp_path / "text", tables=list(MONEY), format="tbl", layout=text_layout
    )
    for delimited in text:
        columns = MONEY[delimited.table].split()
        data = pa.concat_tables(
            pq.ParquetFile(stat.path).read(columns=["trip_id", *columns])
            for stat in parquet
            if stat.table == delimited.table
        ).replace_schema_metadata(None)
        assert [data.schema.field(name).type for name in columns] == [MONEY_TYPE] * len(columns), delimited.table
        # Parsing a third decimal place into scale 2 raises, so this also checks the text holds whole cents.
        options = pyarrow.csv.ConvertOptions(
            include_columns=["trip_id", *columns], column_types=dict.fromkeys(columns, MONEY_TYPE)
        )
        expected = pyarrow.csv.read_csv(delimited.path, convert_options=options)
        if arrangement == "partitioned":
            data, expected = data.sort_by("trip_id"), expected.sort_by("trip_id")
        assert data.equals(expected), delimited.table


def test_key_ranges_cover_the_zone_and_trip_ids():
    ranges = benchbox_datagen.key_ranges("nyctaxi", 0.01)
    assert ranges["taxi_zones"]["location_id"] == (1, 265)
    rows = benchbox_datagen.row_counts("nyctaxi", 0.01)
    for table in TRIP_TABLES:
        assert ranges[table]["trip_id"] == (0, rows[table] - 1)
    for table, count in rows.items():
        batches = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("nyctaxi", table, 0.01))
        assert batches.read_all().num_rows == count


def test_delimited_files_are_csv_with_a_header_named_as_the_legacy_files(tmp_path):
    benchbox_datagen.write_tables("nyctaxi", 0.01, tmp_path, format="tbl")
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(f"{table}.csv" for table in TABLES)
    zones = (tmp_path / "taxi_zones.csv").read_text().splitlines()
    assert zones[:2] == ["location_id,borough,zone,service_zone", "1,EWR,Newark Airport,EWR"]
    assert len(zones) == 266
    trips = (tmp_path / "trips.csv").read_text().splitlines()
    assert trips[0].startswith("trip_id,vendor_id,pickup_datetime,dropoff_datetime,passenger_count,trip_distance,")
    assert len(trips) == 12_001
    fields = trips[1].split(",")
    assert fields[0] == "0" and fields[2].startswith("2019-") and fields[13] == "0.50" and fields[16] == "0.30"
    assert (tmp_path / "hvfhv_trips.csv").read_text().splitlines()[1].split(",")[0] == "0"


def test_hvfhv_trips_start_in_february():
    table = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("nyctaxi", "hvfhv_trips", 0.01)).read_all()
    months = {value.month for value in table.column("pickup_datetime").to_pylist()}
    assert months == set(range(2, 13))


def test_seed_defaults_to_42_and_changes_the_trips_but_not_the_zones(tmp_path):
    def files(seed):
        directory = tmp_path / str(seed)
        benchbox_datagen.write_tables("nyctaxi", 0.01, directory, format="tbl", seed=seed)
        return {table: sha256(str(directory / f"{table}.csv")) for table in TABLES}

    default, explicit, other = files(None), files(42), files(43)
    assert default == explicit
    assert other["taxi_zones"] == default["taxi_zones"]
    for table in TRIP_TABLES:
        assert other[table] != default[table], table


def test_files_do_not_depend_on_threads(tmp_path):
    for fmt in ("tbl", "parquet"):
        hashes = []
        for threads in (1, 4, None):
            directory = tmp_path / f"{fmt}-{threads}"
            stats = benchbox_datagen.write_tables("nyctaxi", 0.01, directory, format=fmt, threads=threads)
            hashes.append([sha256(stat.path) for stat in stats])
        assert hashes[0] == hashes[1] == hashes[2]


def test_table_scales_equal_row_counts():
    scales = benchbox_datagen.table_scales("nyctaxi", 0.01)
    for table, rows in benchbox_datagen.row_counts("nyctaxi", 0.01).items():
        assert scales[table] == {"id_count": rows, "source_rows": rows}


def test_refresh_sets_are_not_available(tmp_path):
    with pytest.raises(ValueError, match="no refresh sets"):
        benchbox_datagen.write_refresh("nyctaxi", 0.01, tmp_path)
