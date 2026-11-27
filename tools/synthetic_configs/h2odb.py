import random
from pathlib import Path

from synthetic_configs.base import SyntheticConfig, scaled

BASE_TRIPS = 10_000_000
NATURAL_KEY = ["pickup_datetime", "pickup_longitude", "pickup_latitude", "dropoff_longitude", "dropoff_latitude"]


def expected_rows(scale_factor: float) -> dict[str, int]:
    return {"trips": scaled(BASE_TRIPS, scale_factor)}


def legacy_generate(scale_factor: float, seed: int, out: Path) -> None:
    from benchbox.core.h2odb.generator import H2ODataGenerator

    generator = H2ODataGenerator(scale_factor=scale_factor, output_dir=out, quiet=True)
    random.seed(seed)
    generator.generate_data()


def queries() -> dict[str, str]:
    from benchbox.core.h2odb.queries import H2OQueryManager

    return H2OQueryManager().get_all_queries()


def benchbox_schema() -> dict:
    from benchbox.core.h2odb.benchmark import H2OBenchmark

    return H2OBenchmark(scale_factor=0.01).get_schema()


CONFIG = SyntheticConfig(
    name="h2odb",
    tables=["trips"],
    primary_keys={"trips": NATURAL_KEY},
    foreign_keys=[],
    expected_rows=expected_rows,
    queries=queries,
    legacy_generate=legacy_generate,
    benchbox_schema=benchbox_schema,
    budgets={
        (1.0, "tbl"): (15.0, 512),
        (1.0, "parquet"): (15.0, 512),
        (10.0, "tbl"): (150.0, 512),
        (10.0, "parquet"): (150.0, 512),
    },
)
