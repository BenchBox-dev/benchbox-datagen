import json
from pathlib import Path

import benchbox_datagen

OUTPUT = Path(__file__).resolve().parents[1] / "tests/data/part_boundaries.json"

PARTS = (2, 4, 8)
SCALE_FACTORS = (1, 10, 100)
SYNTHETIC_PARTS = 4
SYNTHETIC_SCALE_FACTORS = {
    "amplab": 1,
    "clickbench": 1,
    "coffeeshop": 1,
    "flightdata": 1,
    "h2odb": 1,
    "joinorder_synthetic": 1,
    "nyctaxi": 1,
    "ssb": 1,
    "tpch_skew": 1,
    "tsbs_devops": 1,
    "vector_search": 1,
}


def case_key(parts: int, scale_factor: float) -> str:
    return f"{parts}/{scale_factor:g}"


def cases() -> dict[str, list[tuple[int, float]]]:
    grid = [(parts, scale_factor) for parts in PARTS for scale_factor in SCALE_FACTORS]
    return {
        "tpch": grid,
        "tpcds": grid,
        **{name: [(SYNTHETIC_PARTS, scale_factor)] for name, scale_factor in SYNTHETIC_SCALE_FACTORS.items()},
    }


def document() -> dict[str, dict[str, dict[str, list[list[int]]]]]:
    return {
        name: {
            case_key(parts, scale_factor): {
                table: [list(rows) for rows in ranges]
                for table, ranges in benchbox_datagen.part_ranges(name, scale_factor, parts).items()
            }
            for parts, scale_factor in grid
        }
        for name, grid in sorted(cases().items())
    }


def text(value: dict) -> str:
    benchmarks = ",\n".join(
        f" {json.dumps(name)}: {{\n"
        + ",\n".join(f"  {json.dumps(case)}: {json.dumps(tables, separators=(',', ':'))}" for case, tables in found.items())
        + "\n }"
        for name, found in value.items()
    )
    return "{\n" + benchmarks + "\n}\n"


def main() -> int:
    OUTPUT.write_text(text(document()), encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
