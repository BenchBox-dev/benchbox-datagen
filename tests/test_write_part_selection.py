from pathlib import Path

import pytest

import benchbox_datagen

SPLIT_CASES = [
    ("tpch", 0.01, "tbl", None, {"nation", "region"}),
    ("tpch", 0.01, "tbl", "zstd", {"nation", "region"}),
    ("ssb", 0.01, "tbl", None, {"date"}),
]


def contents(directory: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in directory.iterdir()}


@pytest.mark.parametrize(("benchmark", "scale", "fmt", "codec", "whole"), SPLIT_CASES)
def test_disjoint_selections_equal_a_full_parts_run(tmp_path, benchmark, scale, fmt, codec, whole):
    common = {"format": fmt, "compression": codec, "parts": 4}
    benchbox_datagen.write_tables(benchmark, scale, tmp_path / "full", **common)
    benchbox_datagen.write_tables(benchmark, scale, tmp_path / "a", part=[1, 2], **common)
    stats = benchbox_datagen.write_tables(benchmark, scale, tmp_path / "b", part=(3, 4), **common)
    first, second = contents(tmp_path / "a"), contents(tmp_path / "b")
    assert not set(first) & set(second)
    assert {**first, **second} == contents(tmp_path / "full")
    assert {stat.table for stat in stats}.isdisjoint(whole)


def test_a_single_int_selects_one_part(tmp_path):
    stats = benchbox_datagen.write_tables("tpch", 0.01, tmp_path, format="tbl", parts=3, part=2, tables=["orders", "nation"])
    assert sorted(Path(stat.path).name for stat in stats) == ["orders.tbl.2"]


@pytest.mark.parametrize(
    "part",
    [[], [1, 1], [0], [5], -1],
)
def test_invalid_selections_raise_value_error(tmp_path, part):
    with pytest.raises(ValueError):
        benchbox_datagen.write_tables("tpch", 0.01, tmp_path, format="tbl", parts=4, part=part)
    assert not any(tmp_path.iterdir())


def test_selection_needs_more_than_one_part(tmp_path):
    with pytest.raises(ValueError):
        benchbox_datagen.write_tables("tpch", 0.01, tmp_path, format="tbl", part=1)


def test_a_non_integer_selection_is_a_type_error(tmp_path):
    with pytest.raises(TypeError):
        benchbox_datagen.write_tables("tpch", 0.01, tmp_path, format="tbl", parts=4, part="1")


@pytest.mark.parametrize("codec", [None, "gzip", "zstd"])
@pytest.mark.parametrize(
    ("benchmark", "scale", "tables"),
    [
        ("tpch", 0.01, ["orders", "lineitem", "nation"]),
        ("tpcds", 1.0, ["customer_demographics", "call_center"]),
    ],
)
def test_repeat_and_range_match_local_files(tmp_path, benchmark, scale, tables, codec):
    common = {"format": "tbl", "compression": codec, "parts": 3, "tables": tables}

    def write(name, **selection):
        target = tmp_path / name
        stats = benchbox_datagen.write_tables(benchmark, scale, target, **common, **selection)
        assert {Path(stat.path).name: stat.bytes for stat in stats} == {
            path.name: path.stat().st_size for path in target.iterdir()
        }
        return contents(target)

    reference = write("all")
    first = write("first", part=[2, 1])
    last = write("last", part=3)
    assert not first.keys() & last.keys()
    assert first | last == reference
    assert write("first", part=[1, 2]) == first
    assert write("retry", part=3) == last
    assert any(name.startswith(f"{tables[0]}.tbl.3") for name in last)
    assert not any(name.startswith(f"{tables[-1]}.tbl") for name in last)
    whole_table = {name: data for name, data in reference.items() if name.startswith(f"{tables[-1]}.tbl")}
    assert whole_table
    common["tables"] = tables[-1:]
    assert write("owner", part=1) == whole_table
    assert write("nonowner", part=2) == {}


def test_tpcds_sales_and_returns_share_the_same_owner(tmp_path):
    tables = ["store_sales", "store_returns", "catalog_sales", "catalog_returns"]
    parts = 1024
    ranges = benchbox_datagen.part_ranges("tpcds", 10.0, parts, {})
    for sales, returns in zip(tables[::2], tables[1::2]):
        assert ranges[sales] == ranges[returns]
    for part in (2, parts):
        stats = benchbox_datagen.write_tables(
            "tpcds", 10.0, tmp_path / str(part), part=part, format="tbl", parts=parts, tables=tables
        )
        assert {Path(stat.path).name for stat in stats} == {f"{table}.tbl.{part}" for table in tables}
        assert all(stat.rows > 0 for stat in stats)
