import hashlib
from pathlib import Path

import pytest

import benchbox_datagen

CASES = [
    ("tpch", 0.01),
    ("tpcds", 0.01),
    ("ssb", 0.01),
    ("amplab", 0.001),
    ("clickbench", 0.0001),
    ("coffeeshop", 0.001),
    ("flightdata", 0.001),
    ("h2odb", 0.001),
    ("joinorder_synthetic", 0.001),
    ("nyctaxi", 0.001),
    ("tpch_skew", 0.01),
    ("tsbs_devops", 0.01),
    ("vector_search", 0.001),
]


def digests(stats):
    return {Path(stat.path).name: (stat.table, stat.rows, hashlib.sha256(Path(stat.path).read_bytes()).hexdigest()) for stat in stats}


@pytest.mark.parametrize(("benchmark", "scale"), CASES)
@pytest.mark.parametrize("fmt", ["tbl", "parquet"])
def test_selected_tables_equal_the_same_files_of_a_full_write(tmp_path, benchmark, scale, fmt):
    names = benchbox_datagen.table_names(benchmark)
    chosen = [names[-1], names[0]]
    full = digests(benchbox_datagen.write_tables(benchmark, scale, tmp_path / "full", format=fmt))
    selected_stats = benchbox_datagen.write_tables(benchmark, scale, tmp_path / "part", format=fmt, tables=chosen)
    selected = digests(selected_stats)
    assert {table for table, _, _ in selected.values()} == set(chosen)
    assert [stat.table for stat in selected_stats] == [name for name in names if name in chosen]
    assert selected == {name: value for name, value in full.items() if value[0] in chosen}
    assert sorted(path.name for path in (tmp_path / "part").iterdir()) == sorted(selected)


def test_a_selection_ignores_case_and_repeats_and_follows_parts_and_options(tmp_path):
    full = digests(benchbox_datagen.write_tables("tpch", 0.01, tmp_path / "full", format="tbl", parts=3))
    stats = benchbox_datagen.write_tables(
        "tpch", 0.01, tmp_path / "part", format="tbl", parts=3, tables=["ORDERS", "orders", "nation"]
    )
    assert {stat.table for stat in stats} == {"orders", "nation"}
    assert digests(stats) == {name: value for name, value in full.items() if value[0] in ("orders", "nation")}
    options = {"num_hosts": 2, "duration_days": 1, "interval_seconds": 600}
    full = digests(benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path / "t-full", format="tbl", options=options))
    cpu = benchbox_datagen.write_tables("tsbs_devops", 0.01, tmp_path / "t-cpu", format="tbl", options=options, tables=["cpu"])
    assert digests(cpu) == {"cpu.csv": full["cpu.csv"]}


@pytest.mark.parametrize(
    ("tables", "message"),
    [([], "at least one table"), (["lineitem", "nope"], "unknown tpch table")],
)
def test_an_invalid_selection_raises_before_writing_anything(tmp_path, tables, message):
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.write_tables("tpch", 0.01, tmp_path, format="tbl", tables=tables)
    assert list(tmp_path.iterdir()) == []


def test_a_bare_string_is_not_a_table_list(tmp_path):
    with pytest.raises(TypeError):
        benchbox_datagen.write_tables("tpch", 0.01, tmp_path, format="tbl", tables="nation")
