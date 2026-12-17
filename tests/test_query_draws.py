import json
import random
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import benchbox_datagen
import pytest
from benchbox_datagen import nyctaxi_query_draw, tpcds_query_order, tsbs_query_draw

FROZEN = json.loads((Path(__file__).parent / "data" / "query_draws.json").read_text(encoding="utf-8"))
DRAWS = [case for benchmark in ("tsbs_devops", "nyctaxi") for case in FROZEN[benchmark]]


@pytest.mark.parametrize("case", DRAWS, ids=lambda case: f"{case['function']}-{case['args']}")
def test_frozen_benchbox_query_draws(case):
    draw = getattr(benchbox_datagen, case["function"])
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: draw(*case["args"]), range(12)))
    assert results == [tuple(case["expected"])] * 12


@pytest.mark.parametrize(
    ("draw", "inputs"),
    [
        (tsbs_query_draw, (1, "by-region", 24, 1, 0, 4)),
        (tsbs_query_draw, (1, "by-region", 24, 1, 7, 0)),
        (nyctaxi_query_draw, (1, "airport-trips", 100, 30, 0)),
    ],
)
def test_empty_choice_rejected(draw, inputs):
    with pytest.raises(ValueError):
        draw(*inputs)


@pytest.mark.parametrize("seed", [0, -1, 19620718, 4294967297, -(2**63), 2**63 - 1])
def test_random_order_uses_the_effective_seed_not_global_state(seed):
    items = list(range(1, 100))
    expected = items.copy()
    random.Random(seed).shuffle(expected)
    state = random.getstate()
    assert tpcds_query_order(items, standard=False, seed=12, random_seed=seed) == expected
    assert tpcds_query_order(items, standard=True, seed=None, random_seed=seed) == expected
    assert items == list(range(1, 100))
    assert random.getstate() == state


def test_standard_order_uses_the_stream_seed_not_the_parameter_seed():
    for case in FROZEN["tpcds"]:
        assert tpcds_query_order(*case["args"], **case["kwargs"]) == case["expected"]
