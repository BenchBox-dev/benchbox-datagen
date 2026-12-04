import contextlib
from pathlib import Path
from unittest import mock

from synthetic_configs.base import SyntheticConfig

AIRLINES = 25
AIRPORTS = 50
LAST_YEAR = 2024
FIRST_YEAR = 1987
MONTHS_PER_SCALE = 41
MAX_MONTHS = (LAST_YEAR - FIRST_YEAR + 1) * 12
MASK = (1 << 64) - 1
WEEKEND_FACTOR = 0.85
QUERY_SCALES = (0.01, 0.1)


def unavailable(year: int, month: int) -> bool:
    return (year == 1987 and month <= 9) or 1990 <= year <= 1999


def window(scale_factor: float) -> list[tuple[int, int]]:
    wanted = min(max(1, round(scale_factor * MONTHS_PER_SCALE)), MAX_MONTHS)
    months, year, month = [], LAST_YEAR, 12
    while len(months) < wanted and year >= FIRST_YEAR:
        if not unavailable(year, month):
            months.append((year, month))
        month -= 1
        if month == 0:
            month, year = 12, year - 1
    return months


def mix(value: int) -> int:
    z = (value + 0x9E3779B97F4A7C15) & MASK
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
    return z ^ (z >> 31)


def daily_flights(year: int, month: int) -> int:
    low, high = {2020: (5_000, 12_000), 2021: (12_000, 18_000)}.get(year, (18_000, 25_000))
    return low + mix(year * 12 + month) % (high - low + 1)


def month_flights(year: int, month: int) -> int:
    import calendar
    import datetime

    daily = daily_flights(year, month)
    total = 0
    for day in range(1, calendar.monthrange(year, month)[1] + 1):
        weekend = datetime.date(year, month, day).weekday() >= 5
        total += int(daily * WEEKEND_FACTOR) if weekend else daily
    return total


def expected_rows(scale_factor: float) -> dict[str, int]:
    return {
        "airlines": AIRLINES,
        "airports": AIRPORTS,
        "flights": sum(month_flights(year, month) for year, month in window(scale_factor)),
    }


def legacy_generate(scale_factor: float, seed: int, out: Path) -> None:
    from benchbox.core.flightdata import downloader

    def offline(self, writer, url, year, month, start_id):
        raise OSError("BTS download disabled for the synthetic comparison")

    with contextlib.ExitStack() as stack:
        stack.enter_context(mock.patch.object(downloader.FlightDataDownloader, "_download_bts_month", offline))
        stack.enter_context(
            mock.patch.object(downloader.FlightDataDownloader, "_prefetching_months", contextlib.nullcontext)
        )
        downloader.FlightDataDownloader(
            scale_factor=scale_factor, output_dir=out, seed=seed, quiet=True, allow_synthetic_fallback=True
        ).download()


def scale_queries(scale_factor: float) -> dict[str, str]:
    from benchbox.core.flightdata.queries import FlightDataQueryManager

    oldest_year, oldest_month = window(scale_factor)[-1]
    manager = FlightDataQueryManager(f"{oldest_year}-{oldest_month:02d}-01", f"{LAST_YEAR + 1}-01-01")
    return manager.get_queries()


def benchbox_schema() -> dict:
    from benchbox.core.flightdata.schema import FLIGHT_SCHEMA

    return FLIGHT_SCHEMA


CONFIG = SyntheticConfig(
    name="flightdata",
    tables=["airlines", "airports", "flights"],
    primary_keys={"airlines": ["code"], "airports": ["code"], "flights": ["flight_id"]},
    foreign_keys=[
        ("flights", "origin", "airports", "code"),
        ("flights", "dest", "airports", "code"),
        ("flights", "reporting_airline", "airlines", "code"),
    ],
    expected_rows=expected_rows,
    queries=lambda: scale_queries(QUERY_SCALES[0]),
    scale_queries=scale_queries,
    legacy_generate=legacy_generate,
    benchbox_schema=benchbox_schema,
    budgets={
        (1.0, "tbl"): (45.0, 768),
        (1.0, "parquet"): (60.0, 768),
    },
    legacy_suffix="csv",
    legacy_delimiter=",",
    legacy_header=True,
    distribution_scales=(0.1,),
    query_scales=QUERY_SCALES,
    verify_scales=QUERY_SCALES,
)
