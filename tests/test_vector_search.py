import hashlib
from pathlib import Path

import pyarrow as pa
import pytest

import benchbox_datagen

TABLES = ["vectors", "vector_queries"]


def sha256(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(table, dimensions=None, scale=0.001):
    options = None if dimensions is None else {"dimensions": dimensions}
    stream = benchbox_datagen.generate_table("vector_search", table, scale, options=options)
    return pa.RecordBatchReader.from_stream(stream).read_all()


def test_the_default_dimension_is_128_and_explicit_128_is_identical(tmp_path):
    default = benchbox_datagen.write_tables("vector_search", 0.001, tmp_path / "default", format="tbl")
    explicit = benchbox_datagen.write_tables(
        "vector_search", 0.001, tmp_path / "explicit", format="tbl", options={"dimensions": 128}
    )
    assert [sha256(stat.path) for stat in default] == [sha256(stat.path) for stat in explicit]
    assert read("vectors").schema.field("embedding").type == pa.list_(pa.float32(), 128)


@pytest.mark.parametrize("dimensions", [1, 2, 7, 128, 1536])
def test_vectors_have_the_requested_width_and_unit_norm(dimensions):
    for table, column in (("vectors", "embedding"), ("vector_queries", "query_vector")):
        batch = read(table, dimensions)
        assert batch.schema.field(column).type == pa.list_(pa.float32(), dimensions)
        for row in batch.column(column).to_pylist()[:20]:
            assert len(row) == dimensions
            assert abs(sum(value * value for value in row) - 1.0) < 1e-5


@pytest.mark.parametrize("dimensions", [1, 1536])
def test_row_counts_and_other_columns_do_not_depend_on_the_dimension(dimensions):
    options = {"dimensions": dimensions}
    assert benchbox_datagen.row_counts("vector_search", 0.001, options=options) == benchbox_datagen.row_counts(
        "vector_search", 0.001
    )
    assert benchbox_datagen.key_ranges("vector_search", 0.001, options=options) == benchbox_datagen.key_ranges(
        "vector_search", 0.001
    )
    assert read("vectors", dimensions).column("doc_id").to_pylist() == read("vectors").column("doc_id").to_pylist()


def test_delimited_output_and_parquet_follow_the_dimension(tmp_path):
    options = {"dimensions": 5}
    benchbox_datagen.write_tables("vector_search", 0.001, tmp_path / "tbl", format="tbl", options=options)
    first = (tmp_path / "tbl" / "vectors.csv").read_text().splitlines()[1].split("|")[1]
    assert first.startswith("[") and first.endswith("]") and len(first.split(",")) == 5
    stats = benchbox_datagen.write_tables("vector_search", 0.001, tmp_path / "pq", format="parquet", options=options)
    assert {stat.table: stat.rows for stat in stats} == {"vectors": 1000, "vector_queries": 100}


def test_files_do_not_depend_on_threads(tmp_path):
    for fmt in ("tbl", "parquet"):
        hashes = []
        for threads in (1, 4, None):
            stats = benchbox_datagen.write_tables(
                "vector_search",
                0.001,
                tmp_path / f"{fmt}-{threads}",
                format=fmt,
                threads=threads,
                options={"dimensions": 1536},
            )
            hashes.append([sha256(stat.path) for stat in stats])
        assert hashes[0] == hashes[1] == hashes[2]


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"dimensions": 0}, "dimensions.*between 1 and 65536"),
        ({"dimensions": 65537}, "between 1 and 65536"),
        ({"dimensions": -1}, "non-negative integer"),
        ({"dimensions": 1.5}, "non-negative integer"),
        ({"dimensions": "128"}, "non-negative integer"),
        ({"dimensions": True}, "got a bool"),
        ({"dims": 128}, "unknown option"),
    ],
)
def test_invalid_dimensions_are_rejected_before_any_output(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.row_counts("vector_search", 0.001, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.generate_table("vector_search", "vectors", 0.001, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.write_tables("vector_search", 0.001, tmp_path, format="tbl", options=options)
    assert list(tmp_path.iterdir()) == []
