from collections import Counter

import pytest

from sentineltrade.generator.reference import generate_reference_data


def test_same_seed_gives_identical_data():
    assert generate_reference_data(seed=7) == generate_reference_data(seed=7)


def test_different_seed_gives_different_data():
    assert generate_reference_data(seed=7) != generate_reference_data(seed=8)


def test_requested_sizes_are_respected():
    data = generate_reference_data(seed=1, n_accounts=40, n_instruments=6)
    assert len(data.accounts) == 40
    assert len(data.instruments) == 6


def test_identifiers_are_unique():
    data = generate_reference_data(seed=2, n_accounts=200, n_instruments=30)
    for ids in (
        [a.account_id for a in data.accounts],
        [t.trader_id for t in data.traders],
        [i.instrument_id for i in data.instruments],
        [i.symbol for i in data.instruments],
    ):
        assert len(ids) == len(set(ids))


def test_every_account_has_one_to_max_traders_and_traders_point_to_real_accounts():
    data = generate_reference_data(seed=3, n_accounts=60, max_traders_per_account=3)
    account_ids = {a.account_id for a in data.accounts}
    assert all(t.account_id in account_ids for t in data.traders)
    per_account = Counter(t.account_id for t in data.traders)
    assert set(per_account) == account_ids
    assert all(1 <= n <= 3 for n in per_account.values())


def test_related_accounts_form_groups_of_at_least_two():
    data = generate_reference_data(seed=4, n_accounts=100, related_fraction=0.2)
    groups = Counter(a.group_id for a in data.accounts if a.group_id)
    assert groups, "expected some related accounts"
    assert all(size >= 2 for size in groups.values())
    assert sum(groups.values()) <= 20


def test_zero_related_fraction_gives_no_groups():
    data = generate_reference_data(seed=4, n_accounts=50, related_fraction=0)
    assert all(a.group_id is None for a in data.accounts)


def test_instrument_prices_sit_on_the_tick_grid_and_are_clearly_synthetic():
    data = generate_reference_data(seed=5, n_instruments=40)
    for instrument in data.instruments:
        assert instrument.reference_price % instrument.tick_size == 0
        assert instrument.reference_price > 0
        assert instrument.symbol.startswith("SIM")
        assert instrument.exchange.startswith("SIM")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"n_accounts": 1},
        {"n_instruments": 0},
        {"related_fraction": 1.5},
        {"max_traders_per_account": 0},
    ],
)
def test_invalid_arguments_are_rejected(kwargs):
    with pytest.raises(ValueError):
        generate_reference_data(seed=1, **kwargs)
