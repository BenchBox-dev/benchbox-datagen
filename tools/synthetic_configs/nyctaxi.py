from contextlib import ExitStack
from pathlib import Path
from unittest import mock

from synthetic_configs.base import SyntheticConfig

ZONES = 265
SAMPLE_DIVISOR = 10.0
PROFILES = {
    "trips": (10_000, 100, 12),
    "green_trips": (2_000, 50, 12),
    "hvfhv_trips": (25_000, 100, 11),
    "fhv_trips": (1_000, 25, 12),
}
TRIP_TABLES = list(PROFILES)
QUERY_SEED = 42


def expected_rows(scale_factor: float) -> dict[str, int]:
    rate = min(1.0, scale_factor / SAMPLE_DIVISOR)
    rows = {"taxi_zones": ZONES}
    for table, (monthly, minimum, months) in PROFILES.items():
        rows[table] = max(minimum, int(monthly * rate * 100)) * months
    return rows


def legacy_generate(scale_factor: float, seed: int, out: Path) -> None:
    from benchbox.core.nyctaxi import downloader

    def synthetic_only(self, url, writer, start_trip_id):
        self._record_synthetic_fallback(url)
        return self._generate_synthetic_month(writer, start_trip_id)

    classes = [
        downloader.NYCTaxiDataDownloader,
        downloader.GreenTaxiDataDownloader,
        downloader.HVFHVDataDownloader,
        downloader.FHVDataDownloader,
    ]
    with ExitStack() as stack:
        for cls in classes:
            stack.enter_context(mock.patch.object(cls, "_process_parquet_file", synthetic_only))
        for cls in classes:
            cls(scale_factor=scale_factor, output_dir=out, seed=seed, quiet=True).download()


def queries() -> dict[str, str]:
    from benchbox.core.nyctaxi.queries import NYCTaxiQueryManager

    manager = NYCTaxiQueryManager(
        seed=QUERY_SEED,
        include_green_queries=True,
        include_hvfhv_queries=True,
        include_fhv_queries=True,
        include_cross_type_queries=True,
    )
    return manager.get_queries()


def benchbox_schema() -> dict:
    from benchbox.core.nyctaxi.schema import NYC_TAXI_SCHEMA

    return NYC_TAXI_SCHEMA


CONFIG = SyntheticConfig(
    name="nyctaxi",
    tables=["taxi_zones", "trips", "green_trips", "hvfhv_trips", "fhv_trips"],
    primary_keys={"taxi_zones": ["location_id"], **{table: ["trip_id"] for table in TRIP_TABLES}},
    foreign_keys=[
        (table, column, "taxi_zones", "location_id")
        for table in TRIP_TABLES
        for column in ("pickup_location_id", "dropoff_location_id")
    ],
    expected_rows=expected_rows,
    queries=queries,
    legacy_generate=legacy_generate,
    benchbox_schema=benchbox_schema,
    budgets={
        (1.0, "tbl"): (5.0, 512),
        (1.0, "parquet"): (6.0, 512),
        (10.0, "tbl"): (50.0, 1024),
        (10.0, "parquet"): (60.0, 1024),
    },
    legacy_suffix="csv",
    legacy_delimiter=",",
    legacy_header=True,
)
