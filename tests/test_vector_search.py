import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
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


@pytest.mark.parametrize(
    ("dimensions", "vectors"),
    [(1, 34_599_983), (127, 1_007_889), (128, 1_000_000), (129, 992_219), (1_536, 81_270), (65_537, 1_767), (1_048_576, 105)],
)
def test_vector_counts_scale_by_row_size_and_queries_keep_their_count(dimensions, vectors):
    options = {"dimensions": dimensions}
    assert benchbox_datagen.row_counts("vector_search", 1.0, options=options) == {
        "vectors": vectors,
        "vector_queries": 100,
    }
    assert benchbox_datagen.key_ranges("vector_search", 1.0, options=options)["vectors"]["id"] == (1, vectors)
    assert benchbox_datagen.vector_search_vectors(1.0, dimensions) == vectors


@pytest.mark.parametrize(("scale_factor", "dimensions"), [(1e300, 1), (0.0, 128), (float("nan"), 128), (1.0, 0), (1.0, 1_048_577)])
def test_the_vector_count_rejects_invalid_inputs(scale_factor, dimensions):
    with pytest.raises(ValueError):
        benchbox_datagen.vector_search_vectors(scale_factor, dimensions)


def test_the_default_dimension_keeps_the_legacy_counts():
    assert benchbox_datagen.row_counts("vector_search", 0.001) == {"vectors": 1000, "vector_queries": 100}
    assert benchbox_datagen.row_counts("vector_search", 0.001, options={"dimensions": 128}) == {
        "vectors": 1000,
        "vector_queries": 100,
    }


@pytest.mark.parametrize("dimensions", [1, 1536])
def test_other_columns_do_not_depend_on_the_dimension(dimensions):
    wide = read("vectors", dimensions).column("doc_id").to_pylist()
    plain = read("vectors").column("doc_id").to_pylist()
    shared = min(len(wide), len(plain))
    assert wide[:shared] == plain[:shared]


def test_delimited_output_and_parquet_follow_the_dimension(tmp_path):
    options = {"dimensions": 5}
    benchbox_datagen.write_tables("vector_search", 0.001, tmp_path / "tbl", format="tbl", options=options)
    first = (tmp_path / "tbl" / "vectors.csv").read_text().splitlines()[1].split("|")[1]
    assert first.startswith("[") and first.endswith("]") and len(first.split(",")) == 5
    stats = benchbox_datagen.write_tables("vector_search", 0.001, tmp_path / "pq", format="parquet", options=options)
    assert {stat.table: stat.rows for stat in stats} == {"vectors": 16_172, "vector_queries": 100}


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
        ({"dimensions": 0}, "dimensions.*between 1 and 1048576"),
        ({"dimensions": 1048577}, "between 1 and 1048576"),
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


def first_batch(table, dimensions, scale):
    stream = benchbox_datagen.generate_table("vector_search", table, scale, options={"dimensions": dimensions})
    return next(iter(pa.RecordBatchReader.from_stream(stream)))


@pytest.mark.parametrize("dimensions", [65_537, 131_072, 1_048_576])
def test_dimensions_above_65536_on_small_row_counts(dimensions):
    for table, column in (("vectors", "embedding"), ("vector_queries", "query_vector")):
        batch = first_batch(table, dimensions, 1e-6)
        assert batch.schema.field(column).type == pa.list_(pa.float32(), dimensions)
        assert 1 <= batch.num_rows <= 100
        values = batch.column(column).values
        for row in range(batch.num_rows):
            vector = values.slice(row * dimensions, dimensions).cast(pa.float64())
            assert abs(pc.sum(pc.multiply(vector, vector)).as_py() - 1.0) < 1e-4


def test_wide_vectors_write_and_do_not_depend_on_threads(tmp_path):
    hashes = []
    for threads in (1, 4):
        stats = benchbox_datagen.write_tables(
            "vector_search",
            1e-2,
            tmp_path / str(threads),
            format="parquet",
            threads=threads,
            options={"dimensions": 70_000},
        )
        assert {stat.table: stat.rows for stat in stats} == {"vectors": 16, "vector_queries": 100}
        hashes.append([sha256(stat.path) for stat in stats])
    assert hashes[0] == hashes[1]
