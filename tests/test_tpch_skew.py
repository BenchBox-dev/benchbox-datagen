import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import benchbox_datagen

DATA = Path(__file__).parent / "data"
TABLES = ["nation", "region", "part", "supplier", "partsupp", "customer", "orders", "lineitem"]
UNCHANGED = ["nation", "region", "supplier", "partsupp"]


def sha256(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def test_table_names_and_row_counts_equal_tpch():
    assert benchbox_datagen.table_names("tpch_skew") == TABLES
    for scale in (0.01, 1.0, 10.0):
        assert benchbox_datagen.row_counts("tpch_skew", scale) == benchbox_datagen.row_counts("tpch", scale)
    assert benchbox_datagen.row_counts("tpch_skew", 1.0)["lineitem"] == 6_001_215


def test_stream_and_parquet_schemas_equal_the_benchbox_converter_schemas(tmp_path):
    expected = json.loads((DATA / "tpch_skew_arrow_schemas.json").read_text())
    assert sorted(expected) == sorted(TABLES)
    for table in TABLES:
        schema = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("tpch_skew", table, 0.01)).schema
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[table], table
    for stat in benchbox_datagen.write_tables("tpch_skew", 0.01, tmp_path, format="parquet"):
        schema = pq.read_schema(stat.path)
        assert [[f.name, str(f.type), f.nullable] for f in schema] == expected[stat.table]


def test_key_ranges_and_table_scales_equal_tpch():
    assert benchbox_datagen.key_ranges("tpch_skew", 0.1) == benchbox_datagen.key_ranges("tpch", 0.1)
    assert benchbox_datagen.table_scales("tpch_skew", 0.1) == benchbox_datagen.table_scales("tpch", 0.1)


def test_unchanged_tables_are_the_tpch_files_and_skewed_tables_differ(tmp_path):
    skewed = benchbox_datagen.write_tables("tpch_skew", 0.01, tmp_path / "skew", format="tbl")
    plain = benchbox_datagen.write_tables("tpch", 0.01, tmp_path / "plain", format="tbl")
    skewed, plain = {s.table: sha256(s.path) for s in skewed}, {s.table: sha256(s.path) for s in plain}
    for table in TABLES:
        assert (skewed[table] == plain[table]) == (table in UNCHANGED), table


def test_seed_defaults_to_42_and_changes_the_skewed_tables(tmp_path):
    def lineitem(seed):
        directory = tmp_path / str(seed)
        benchbox_datagen.write_tables("tpch_skew", 0.01, directory, format="tbl", seed=seed)
        return sha256(str(directory / "lineitem.tbl"))

    assert lineitem(None) == lineitem(42)
    assert lineitem(43) != lineitem(42)


def test_files_do_not_depend_on_threads(tmp_path):
    for fmt in ("tbl", "parquet"):
        hashes = []
        for threads in (1, 4, None):
            directory = tmp_path / f"{fmt}-{threads}"
            stats = benchbox_datagen.write_tables("tpch_skew", 0.1, directory, format=fmt, threads=threads)
            hashes.append([sha256(stat.path) for stat in stats])
        assert hashes[0] == hashes[1] == hashes[2]


def test_the_skew_concentrates_on_the_first_keys():
    table = pa.RecordBatchReader.from_stream(benchbox_datagen.generate_table("tpch_skew", "lineitem", 0.1)).read_all()
    keys = table.column("l_partkey").to_pylist()
    assert min(keys) >= 1 and max(keys) <= 20_000
    assert keys.count(1) / len(keys) > 0.05


def test_tpch_skew_refresh_sets_are_not_available(tmp_path):
    with pytest.raises(ValueError, match="no refresh sets"):
        benchbox_datagen.write_refresh("tpch_skew", 0.01, tmp_path)


def test_too_few_suppliers_and_oversized_scales_are_rejected(tmp_path):
    for benchmark in ("tpch", "tpch_skew"):
        with pytest.raises(ValueError, match="four suppliers"):
            benchbox_datagen.row_counts(benchmark, 0.0003)
        with pytest.raises(ValueError, match="four suppliers"):
            benchbox_datagen.generate_table(benchmark, "partsupp", 0.0003)
        with pytest.raises(ValueError, match="four suppliers"):
            benchbox_datagen.write_tables(benchmark, 0.0003, tmp_path, format="tbl")
    for scale in (2.5e10, 1e20):
        with pytest.raises(ValueError, match="scale factor"):
            benchbox_datagen.row_counts("tpch_skew", scale)
        with pytest.raises(ValueError, match="scale factor"):
            benchbox_datagen.generate_table("tpch_skew", "orders", scale)
        with pytest.raises(ValueError, match="scale factor"):
            benchbox_datagen.write_tables("tpch_skew", scale, tmp_path, format="tbl")
    assert list(tmp_path.iterdir()) == []


PRESETS = ["none", "light", "moderate", "heavy", "extreme", "realistic"]


def table_hashes(tmp_path, name, options=None, scale=0.01):
    stats = benchbox_datagen.write_tables("tpch_skew", scale, tmp_path / name, format="tbl", options=options)
    return {stat.table: sha256(stat.path) for stat in stats}


def lineitem(options, table="lineitem", scale=0.01):
    reader = benchbox_datagen.generate_table("tpch_skew", table, scale, options=options)
    return pa.RecordBatchReader.from_stream(reader).read_all()


def test_the_moderate_preset_and_empty_options_are_the_default(tmp_path):
    default = table_hashes(tmp_path, "default")
    assert table_hashes(tmp_path, "empty", {}) == default
    assert table_hashes(tmp_path, "moderate", {"preset": "moderate"}) == default


def test_the_none_preset_is_the_tpch_stream(tmp_path):
    plain = {s.table: sha256(s.path) for s in benchbox_datagen.write_tables("tpch", 0.01, tmp_path / "plain", format="tbl")}
    none = table_hashes(tmp_path, "none", {"preset": "none"})
    assert {t: d for t, d in none.items() if t != "lineitem"} == {t: d for t, d in plain.items() if t != "lineitem"}


@pytest.mark.parametrize("preset", ["light", "heavy", "extreme", "realistic"])
def test_presets_skew_their_tables_and_are_deterministic(tmp_path, preset):
    first = table_hashes(tmp_path, f"{preset}-1", {"preset": preset})
    assert first == table_hashes(tmp_path, f"{preset}-2", {"preset": preset})
    assert first != table_hashes(tmp_path, "default")
    assert first["nation"] == table_hashes(tmp_path, "default")["nation"]


def test_temporal_presets_draw_dates_between_1992_and_1998():
    for preset in ("heavy", "extreme", "realistic"):
        dates = lineitem({"preset": preset}, "orders").column("o_orderdate").to_pylist()
        assert min(dates).isoformat() >= "1992-01-01" and max(dates).isoformat() <= "1998-12-31"
    default = lineitem(None, "orders").column("o_orderdate").to_pylist()
    realistic = lineitem({"preset": "realistic"}, "orders").column("o_orderdate").to_pylist()
    assert default == realistic


def test_supplier_container_and_returnflag_columns_follow_their_skews(tmp_path):
    plain = benchbox_datagen.generate_table("tpch", "supplier", 0.01)
    plain_nations = pa.RecordBatchReader.from_stream(plain).read_all().column("s_nationkey").to_pylist()
    heavy = lineitem({"preset": "heavy"}, "supplier").column("s_nationkey").to_pylist()
    assert heavy != plain_nations
    containers = lineitem({"preset": "extreme"}, "part").column("p_container").to_pylist()
    assert containers.count("SM CASE") / len(containers) > 0.1
    flags = lineitem({"returnflag_skew": 0.8}).column("l_returnflag").to_pylist()
    assert set(flags) <= {"N", "R", "A"} and flags.count("N") > flags.count("A")


def test_custom_options_start_from_the_legacy_configuration_defaults(tmp_path):
    plain = {s.table: sha256(s.path) for s in benchbox_datagen.write_tables("tpch", 0.01, tmp_path / "plain", format="tbl")}
    custom = table_hashes(tmp_path, "custom", {"customer_nation_skew": 0.9})
    assert custom["customer"] != plain["customer"]
    unchanged = {"customer", "lineitem"}
    assert {table: digest for table, digest in custom.items() if table not in unchanged} == {
        table: digest for table, digest in plain.items() if table not in unchanged
    }
    assert custom["lineitem"] == table_hashes(tmp_path, "none", {"preset": "none"})["lineitem"]
    assert table_hashes(tmp_path, "gated", {"preset": "heavy", "enable_join_skew": False})["lineitem"] != (
        table_hashes(tmp_path, "heavy", {"preset": "heavy"})["lineitem"]
    )


@pytest.mark.parametrize("distribution", ["zipfian", "normal", "exponential", "uniform"])
def test_every_distribution_keeps_values_inside_the_domain(distribution):
    options = {"distribution_type": distribution, "customer_nation_skew": 0.7, "customer_segment_skew": 0.7}
    customer = lineitem(options, "customer")
    nations = customer.column("c_nationkey").to_pylist()
    assert min(nations) >= 0 and max(nations) <= 24
    assert set(customer.column("c_mktsegment").to_pylist()) <= {
        "AUTOMOBILE",
        "BUILDING",
        "FURNITURE",
        "HOUSEHOLD",
        "MACHINERY",
    }


def test_row_counts_key_ranges_and_scales_do_not_depend_on_the_preset():
    for preset in PRESETS:
        options = {"preset": preset}
        assert benchbox_datagen.row_counts("tpch_skew", 0.1, options=options) == benchbox_datagen.row_counts("tpch", 0.1)
        assert benchbox_datagen.key_ranges("tpch_skew", 0.1, options=options) == benchbox_datagen.key_ranges("tpch", 0.1)
        assert benchbox_datagen.table_scales("tpch_skew", 0.1, options=options) == benchbox_datagen.table_scales("tpch", 0.1)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"preset": "severe"}, "unknown preset"),
        ({"preset": 3}, "must be a string"),
        ({"distribution_type": "pareto"}, "unknown distribution"),
        ({"bogus": 1}, "unknown option"),
        ({"part_brand_skew": 1.5}, "part_brand_skew.*between 0 and 1"),
        ({"part_brand_skew": -0.1}, "between 0 and 1"),
        ({"part_brand_skew": float("nan")}, "between 0 and 1"),
        ({"part_brand_skew": "high"}, "must be a number"),
        ({"part_brand_skew": True}, "must be a number"),
        ({"enable_join_skew": 1}, "must be a bool"),
        ({"concentration_start": 0.9, "concentration_end": 0.8}, "concentration_start"),
    ],
)
def test_invalid_options_are_rejected_before_any_output(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.row_counts("tpch_skew", 0.01, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.generate_table("tpch_skew", "customer", 0.01, options=options)
    with pytest.raises(ValueError, match=message):
        benchbox_datagen.write_tables("tpch_skew", 0.01, tmp_path, format="tbl", options=options)
    assert list(tmp_path.iterdir()) == []


def test_options_for_other_benchmarks_are_rejected(tmp_path):
    with pytest.raises(ValueError, match="takes no options"):
        benchbox_datagen.row_counts("tpch", 0.01, options={"preset": "heavy"})
    assert benchbox_datagen.row_counts("tpch", 0.01, options={}) == benchbox_datagen.row_counts("tpch", 0.01)
