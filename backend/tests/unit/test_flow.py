from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from sentineltrade.common.events import EventType, parse_event, serialize_event
from sentineltrade.generator.flow import FlowConfig, generate_normal_flow
from tests.consistency import check_consistency, count_by_type


@pytest.fixture(scope="module")
def result():
    return generate_normal_flow(FlowConfig(seed=11, duration_seconds=120))


def test_same_config_gives_identical_events(result):
    again = generate_normal_flow(FlowConfig(seed=11, duration_seconds=120))
    assert [serialize_event(e) for e in again.events] == [serialize_event(e) for e in result.events]


def test_different_seed_gives_different_events(result):
    other = generate_normal_flow(FlowConfig(seed=12, duration_seconds=120))
    assert [serialize_event(e) for e in other.events] != [serialize_event(e) for e in result.events]


def test_stream_is_internally_consistent(result):
    check_consistency(result.events, result.reference)


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_consistency_holds_across_seeds_and_dense_books(seed):
    config = FlowConfig(
        seed=seed, duration_seconds=60, arrival_rate=80, n_accounts=8, n_instruments=2
    )
    data = generate_normal_flow(config)
    check_consistency(data.events, data.reference)


def test_stream_contains_every_normal_event_type(result):
    counts = count_by_type(result.events)
    for event_type in (
        EventType.ORDER_NEW,
        EventType.ORDER_MODIFY,
        EventType.ORDER_CANCEL,
        EventType.TRADE_EXECUTION,
        EventType.MARKET_PRICE,
    ):
        assert counts[event_type] > 0, event_type


def test_every_event_survives_a_wire_round_trip(result):
    for event in result.events:
        assert parse_event(serialize_event(event)) == event


def test_events_fall_inside_the_simulated_window(result):
    config = FlowConfig(seed=11, duration_seconds=120)
    end = config.start + timedelta(seconds=config.duration_seconds, milliseconds=100)
    assert all(config.start <= e.event_ts <= end for e in result.events)


def test_volume_follows_the_configured_rate():
    config = FlowConfig(seed=3, duration_seconds=100, arrival_rate=30)
    counts = count_by_type(generate_normal_flow(config).events)
    actions = counts[EventType.ORDER_NEW] + counts[EventType.ORDER_MODIFY]
    actions += counts[EventType.ORDER_CANCEL]  # includes the few market-order remainders
    expected = config.arrival_rate * config.duration_seconds
    assert 0.8 * expected <= actions <= 1.3 * expected


def test_quotes_are_emitted_for_each_instrument_at_the_configured_interval(result):
    quotes = [e for e in result.events if e.event_type is EventType.MARKET_PRICE]
    per_instrument = len(quotes) / len(result.reference.instruments)
    assert per_instrument == 120 / 5 + 1  # t = 0, 5, ..., 120


def test_start_time_is_configurable():
    start = datetime(2027, 3, 1, 8, 0, tzinfo=UTC)
    data = generate_normal_flow(FlowConfig(seed=1, duration_seconds=5, start=start))
    assert min(e.event_ts for e in data.events) >= start


@pytest.mark.parametrize(
    "kwargs",
    [
        {"duration_seconds": 0},
        {"arrival_rate": -1},
        {"n_accounts": 1},
        {"cancel_share": 1.2},
        {"unknown_option": 1},
    ],
)
def test_invalid_config_is_rejected(kwargs):
    with pytest.raises(ValidationError):
        FlowConfig(**kwargs)


def test_shares_that_leave_no_room_for_new_orders_are_rejected():
    with pytest.raises(ValueError):
        generate_normal_flow(FlowConfig(cancel_share=0.7, modify_share=0.3))
