import random
from concurrent.futures import ThreadPoolExecutor

import pytest
from benchbox_datagen import nyctaxi_query_draw, tpcds_query_order, tsbs_query_draw


@pytest.mark.parametrize(
    ("draw", "inputs", "expected"),
    [
        (tsbs_query_draw, (0, "by-region", 24, 1, 1, 4), (15, 0, 1)),
        (tsbs_query_draw, (4294967297, "by-region", 72, 1, 7, 4), (10, 6, 2)),
        (nyctaxi_query_draw, (0, "airport-trips", 364, 90, 15), (195, 13)),
        (nyctaxi_query_draw, (4294967297, "airport-trips", 366, 90, 15), (225, 4)),
        (nyctaxi_query_draw, (42, "single-day-summary", 1, 1, 15), (0, 11)),
        (nyctaxi_query_draw, (42, "single-day-summary", 1, 30, 15), (0, 11)),
    ],
)
def test_frozen_benchbox_query_draws(draw, inputs, expected):
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: draw(*inputs), range(12)))
    assert results == [expected] * 12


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
    items = [97, 1, 14, 23, 39, 64, 6]
    assert tpcds_query_order(items, standard=True, seed=4294967297, random_seed=0) == [97, 39, 64, 23, 6, 1, 14]
