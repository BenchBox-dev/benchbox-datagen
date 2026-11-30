import hashlib
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen

sys.path.insert(0, str(Path(__file__).parent.parent / "tools"))

import bench_budgets

DATA = Path(__file__).parent / "data"
TABLES = ["trips"]


def sha256(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def test_table_names_and_row_counts():
    assert benchbox_datagen.table_names("h2odb") == TABLES
    assert benchbox_datagen.row_counts("h2odb", 0.01) == {"trips": 100_000}
    assert benchbox_datagen.row_counts("h2odb", 10.0) == {"trips": 100_000_000}


def test_stream_and_parquet_schemas_equal_the_benchbox_converter_schemas(tmp_path):
    expected = json.loads((DATA / "h2odb_arrow_schemas.json").read_text())
    assert sorted(expected) == sorted(TABLES)
    schema = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("h2odb", "trips", 0.01)).schema
    assert [[f.name, str(f.type), f.nullable] for f in schema] == expected["trips"]
    for stat in benchbox_datagen.write_tables("h2odb", 0.01, tmp_path, format="parquet"):
        schema = pq.read_schema(stat.path)
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[stat.table]


def test_seed_defaults_to_42_and_changes_the_data(tmp_path):
    def trips(seed):
        directory = tmp_path / str(seed)
        benchbox_datagen.write_tables("h2odb", 0.01, directory, format="tbl", seed=seed)
        return sha256(str(directory / "trips.tbl"))

    assert trips(None) == trips(42)
    assert trips(43) != trips(42)


def test_oversized_scales_are_rejected(tmp_path):
    for scale in (1e10, 1e20):
        with pytest.raises(ValueError, match="scale factor"):
            benchbox_datagen.row_counts("h2odb", scale)
        with pytest.raises(ValueError, match="scale factor"):
            benchbox_datagen.generate_table("h2odb", "trips", scale)
        with pytest.raises(ValueError, match="scale factor"):
            benchbox_datagen.write_tables("h2odb", scale, tmp_path, format="tbl")
    assert list(tmp_path.iterdir()) == []


def test_budget_config_matches_revised_adr():
    assert bench_budgets.BUDGETS[("h2odb", 1.0, "tbl")] == (5.0, 512)
    assert bench_budgets.BUDGETS[("h2odb", 1.0, "parquet")] == (6.0, 512)
    assert bench_budgets.BUDGETS[("h2odb", 10.0, "tbl")] == (50.0, 1024)
    assert bench_budgets.BUDGETS[("h2odb", 10.0, "parquet")] == (60.0, 1024)


def test_key_ranges_table_scales_and_refresh_rejection(tmp_path):
    assert benchbox_datagen.key_ranges("h2odb", 0.01) == {}
    assert benchbox_datagen.table_scales("h2odb", 0.01) == {
        "trips": {"id_count": 100_000, "source_rows": 100_000}
    }
    with pytest.raises(ValueError, match="no refresh sets"):
        benchbox_datagen.write_refresh("h2odb", 0.01, tmp_path)
