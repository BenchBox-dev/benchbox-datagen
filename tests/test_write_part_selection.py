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


PARITY_CASES = [
    ("tpch", 0.01, ["lineitem", "orders", "nation", "region"], {"nation", "region"}, 3),
    ("tpch", 0.01, ["customer", "nation"], {"nation"}, 7),
    (
        "tpcds",
        1.0,
        ["customer_demographics", "web_sales", "web_returns", "call_center"],
        {"web_sales", "web_returns", "call_center"},
        3,
    ),
    ("tpcds", 1.0, ["customer_demographics", "web_sales", "web_returns"], {"web_sales", "web_returns"}, 5),
]
CODECS = [(None, ""), ("gzip", ".gz"), ("zstd", ".zst")]


def expected_names(tables, unsplit, suffix, selection):
    names = []
    for table in tables:
        if table in unsplit:
            names += [f"{table}.tbl{suffix}"] if 1 in selection else []
        else:
            names += [f"{table}.tbl.{part}{suffix}" for part in selection]
    return sorted(names)


@pytest.mark.parametrize(("benchmark", "scale", "tables", "unsplit", "parts"), PARITY_CASES)
@pytest.mark.parametrize(("codec", "suffix"), CODECS)
def test_selections_equal_the_local_all_parts_run(tmp_path, benchmark, scale, tables, unsplit, parts, codec, suffix):
    def write(name, **extra):
        stats = benchbox_datagen.write_tables(
            benchmark, scale, tmp_path / name, format="tbl", compression=codec, parts=parts, tables=tables, **extra
        )
        assert {Path(stat.path).name: stat.bytes for stat in stats} == {
            path.name: path.stat().st_size for path in (tmp_path / name).iterdir()
        }

    everything = list(range(1, parts + 1))
    write("full")
    reference = contents(tmp_path / "full")
    assert sorted(reference) == expected_names(tables, unsplit, suffix, everything)

    selections = {
        "reversed": everything[::-1],
        "odd": everything[0::2],
        "even": everything[1::2],
        "range": list(range(2, parts)),
        "tail": [parts],
        "repeat_a": [parts, 2],
        "repeat_b": [parts, 2],
    }
    for name, selection in selections.items():
        write(name, part=selection)
    write("repeat_b", part=selections["repeat_b"])

    for name, selection in selections.items():
        written = contents(tmp_path / name)
        assert sorted(written) == expected_names(tables, unsplit, suffix, selection), name
        assert all(data == reference[file] for file, data in written.items()), name

    odd, even = contents(tmp_path / "odd"), contents(tmp_path / "even")
    assert not set(odd) & set(even)
    assert {**odd, **even} == reference


@pytest.mark.parametrize("selection", [[1], [3, 1], [4, 2, 1], [2], [4, 3]])
def test_tpcds_sales_and_returns_are_written_together(tmp_path, selection):
    tables = ["store_sales", "store_returns", "catalog_sales", "catalog_returns"]
    common = {"format": "tbl", "parts": 4, "tables": tables}
    benchbox_datagen.write_tables("tpcds", 1.0, tmp_path / "full", **common)
    benchbox_datagen.write_tables("tpcds", 1.0, tmp_path / "picked", part=selection, **common)
    expected = contents(tmp_path / "full") if 1 in selection else {}
    assert contents(tmp_path / "picked") == expected
