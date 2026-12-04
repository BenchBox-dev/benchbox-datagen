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


SKEWED_WORDS = {
    "customer_segment_skew": ("customer", "c_mktsegment"),
    "part_brand_skew": ("part", "p_brand"),
    "part_type_skew": ("part", "p_type"),
    "part_container_skew": ("part", "p_container"),
    "order_priority_skew": ("orders", "o_orderpriority"),
    "shipmode_skew": ("lineitem", "l_shipmode"),
    "returnflag_skew": ("lineitem", "l_returnflag"),
}
TAIL_REASON = (
    "a skewed word column draws rare tail values whose presence varies by seed in both generators; "
    "the distribution metrics judge it"
)


def conditional_metric_exclusions(legacy: dict, library_run: dict) -> dict[tuple[str, str, str], str]:
    if legacy.get("options") is None:
        return {}
    config = legacy_config(legacy["options"], 0)
    if not config.enable_attribute_skew:
        return {}
    return {
        (*SKEWED_WORDS[name], "value_set"): TAIL_REASON
        for name in SKEWED_WORDS
        if getattr(config.attribute_skew, name) > 0
    }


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
    conditional_metric_exclusions=conditional_metric_exclusions,
    benchbox_schema=benchbox_schema,
    budget_class="tpch",
)
