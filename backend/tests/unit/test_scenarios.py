from datetime import timedelta

import pytest

from sentineltrade.common.events import (
    OrderCancel,
    OrderNew,
    OrderType,
    TradeExecution,
    serialize_event,
)
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.generator.labels import ScenarioCategory, ScenarioLabel
from tests.consistency import check_consistency

SEEDS = [1, 2, 3, 4]


def spoofing_config(seed, **overrides):
    return FlowConfig(seed=seed, duration_seconds=240, spoofing_scenarios=3, **overrides)


@pytest.fixture(scope="module", params=SEEDS)
def run(request):
    return generate_events(spoofing_config(request.param))


def events_of(run, label):
    by_id = {e.event_id: e for e in run.events}
    return [by_id[i] for i in label.event_ids]


def test_no_scenarios_means_no_labels():
    run = generate_events(FlowConfig(seed=1, duration_seconds=30))
    assert run.labels == []
    assert run.skipped_scenarios == 0


def test_every_requested_scenario_is_labelled_or_reported_skipped(run):
    assert len(run.labels) + run.skipped_scenarios == 3


def test_labels_describe_the_scenario(run):
    instruments = {i.instrument_id: i for i in run.reference.instruments}
    for label in run.labels:
        assert label.category is ScenarioCategory.SPOOFING
        assert len(label.account_ids) == 1
        assert label.instrument_id in instruments
        assert label.start_ts < label.end_ts
        assert len(label.order_ids) == 6  # three cycles of two orders
        assert len(set(label.event_ids)) == len(label.event_ids)


def test_large_orders_are_cancelled_within_seconds(run):
    instruments = {i.instrument_id: i for i in run.reference.instruments}
    for label in run.labels:
        events = events_of(run, label)
        large = [e for e in events if isinstance(e, OrderNew) and e.order_type is OrderType.LIMIT]
        assert len(large) == 3
        cancels = {e.order_id: e for e in events if isinstance(e, OrderCancel)}
        for order in large:
            assert order.quantity >= 5 * instruments[order.instrument_id].average_order_size
            cancel = cancels[order.order_id]
            assert (
                timedelta(seconds=1.5) <= cancel.event_ts - order.event_ts <= timedelta(seconds=6)
            )
            assert cancel.quantity <= order.quantity


def test_the_same_account_executes_on_the_opposite_side_while_the_order_is_live(run):
    for label in run.labels:
        events = events_of(run, label)
        account = label.account_ids[0]
        cycles_with_opposite_execution = 0
        for order in (
            e for e in events if isinstance(e, OrderNew) and e.order_type is OrderType.LIMIT
        ):
            cancel = next(
                e for e in events if isinstance(e, OrderCancel) and e.order_id == order.order_id
            )
            cycles_with_opposite_execution += any(
                isinstance(e, TradeExecution)
                and e.account_id == account
                and e.side is order.side.opposite
                and order.event_ts < e.event_ts < cancel.event_ts
                for e in events
            )
        assert cycles_with_opposite_execution >= 2  # allows for a cycle with no counterparty


def test_scenarios_do_not_break_stream_consistency(run):
    check_consistency(run.events, run.reference)


def test_labels_never_appear_on_events(run):
    for event in run.events:
        wire = serialize_event(event).decode()
        assert "SCN-" not in wire
        assert "scenario" not in wire.lower()


def test_generation_with_scenarios_is_deterministic():
    first = generate_events(spoofing_config(7))
    second = generate_events(spoofing_config(7))
    assert [serialize_event(e) for e in first.events] == [serialize_event(e) for e in second.events]
    assert first.labels == second.labels


def test_labels_survive_a_json_round_trip(run):
    for label in run.labels:
        assert ScenarioLabel.model_validate_json(label.model_dump_json()) == label


def test_cycle_count_is_configurable():
    run = generate_events(spoofing_config(2, spoofing_cycles=2))
    assert run.labels
    assert all(len(label.order_ids) == 4 for label in run.labels)


def test_duration_too_short_for_the_scenario_is_rejected():
    with pytest.raises(ValueError, match="too short"):
        generate_events(FlowConfig(duration_seconds=30, spoofing_scenarios=1))
