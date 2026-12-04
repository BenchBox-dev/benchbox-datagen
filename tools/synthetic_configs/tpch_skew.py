from pathlib import Path

from synthetic_configs.base import SyntheticConfig

LINEITEM_ROWS = {0.01: 60175, 0.1: 600572, 1.0: 6001215, 10.0: 59986052}


def expected_rows(scale_factor: float) -> dict[str, int]:
    parts = int(200_000 * scale_factor)
    return {
        "nation": 25,
        "region": 5,
        "part": parts,
        "supplier": int(10_000 * scale_factor),
        "partsupp": parts * 4,
        "customer": int(150_000 * scale_factor),
        "orders": int(1_500_000 * scale_factor),
        "lineitem": LINEITEM_ROWS[scale_factor],
    }


def legacy_config(options: dict | None, seed: int):
    from benchbox.core.tpch_skew.skew_config import SkewConfiguration, SkewPreset, get_preset_config

    options = dict(options or {"preset": "moderate"})
    preset = options.pop("preset", None)
    config = get_preset_config(SkewPreset(preset), seed=seed) if preset else SkewConfiguration(seed=seed)
    for name, value in options.items():
        for target in (config, config.attribute_skew, config.join_skew, config.temporal_skew):
            if hasattr(target, name):
                setattr(target, name, value)
                break
        else:
            raise ValueError(f"unknown tpch_skew option {name!r}")
    return config


def legacy_generate(scale_factor: float, seed: int, out: Path, options: dict | None = None) -> None:
    from benchbox.core.tpch_skew.generator import TPCHSkewDataGenerator

    generator = TPCHSkewDataGenerator(
        scale_factor=scale_factor,
        output_dir=out,
        skew_config=legacy_config(options, seed),
        quiet=True,
        force_regenerate=True,
    )
    generator.generate()


WORD_LISTS = {
    "segments": ("customer", "c_mktsegment"),
    "brands": ("part", "p_brand"),
    "types": ("part", "p_type"),
    "containers": ("part", "p_container"),
    "priorities": ("orders", "o_orderpriority"),
    "shipmodes": ("lineitem", "l_shipmode"),
    "flags": ("lineitem", "l_returnflag"),
}


def word_domains() -> dict[tuple[str, str], list[str]]:
    import ast
    import importlib
    import inspect

    source = inspect.getsource(importlib.import_module("benchbox.core.tpch_skew.generator"))
    domains = {}
    for node in ast.walk(ast.parse(source)):
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in WORD_LISTS
        ):
            expression = ast.Expression(node.value)
            ast.fix_missing_locations(expression)
            domains[WORD_LISTS[node.targets[0].id]] = list(eval(compile(expression, "<legacy>", "eval"), {"__builtins__": {}, "range": range}))
    if set(domains) != set(WORD_LISTS.values()):
        raise RuntimeError(f"legacy generator source no longer defines the word lists: {sorted(domains)}")
    return domains


def queries(scale_factor: float = 1.0) -> dict[str, str]:
    from benchbox.core.tpch_skew.benchmark import TPCHSkewBenchmark

    texts = TPCHSkewBenchmark(scale_factor=scale_factor).get_queries()
    return {f"Q{query_id}": sql for query_id, sql in texts.items()}


def benchbox_schema() -> dict:
    from benchbox.core.tpch_skew.benchmark import TPCHSkewBenchmark

    return TPCHSkewBenchmark(scale_factor=0.01).get_schema()


CONFIG = SyntheticConfig(
    name="tpch_skew",
    tables=["nation", "region", "part", "supplier", "partsupp", "customer", "orders", "lineitem"],
    primary_keys={
        "nation": ["n_nationkey"],
        "region": ["r_regionkey"],
        "part": ["p_partkey"],
        "supplier": ["s_suppkey"],
        "partsupp": ["ps_partkey", "ps_suppkey"],
        "customer": ["c_custkey"],
        "orders": ["o_orderkey"],
        "lineitem": ["l_orderkey", "l_linenumber"],
    },
    foreign_keys=[
        ("nation", "n_regionkey", "region", "r_regionkey"),
        ("supplier", "s_nationkey", "nation", "n_nationkey"),
        ("customer", "c_nationkey", "nation", "n_nationkey"),
        ("partsupp", "ps_partkey", "part", "p_partkey"),
        ("partsupp", "ps_suppkey", "supplier", "s_suppkey"),
        ("orders", "o_custkey", "customer", "c_custkey"),
        ("lineitem", "l_orderkey", "orders", "o_orderkey"),
        ("lineitem", "l_partkey", "part", "p_partkey"),
        ("lineitem", "l_suppkey", "supplier", "s_suppkey"),
    ],
    expected_rows=expected_rows,
    queries=queries,
    scale_queries=queries,
    legacy_generate=legacy_generate,
    legacy_generate_options=legacy_generate,
    word_domains=word_domains,
    benchbox_schema=benchbox_schema,
    budget_class="tpch",
)
