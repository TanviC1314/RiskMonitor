"""The spoofing rule: suspicious, normal and near-threshold cases."""

import random
from datetime import UTC, datetime, timedelta
from itertools import count
from uuid import UUID

import pytest
from pydantic import ValidationError

from sentineltrade.common.events import OrderCancel, OrderModify, OrderNew, TradeExecution
from sentineltrade.detection.config import SpoofingConfig
from sentineltrade.detection.spoofing import SpoofingDetector
from sentineltrade.generator.flow import FlowConfig, generate_events

START = datetime(2026, 1, 15, 9, 0, tzinfo=UTC)
ids = count(1)


def event(
    cls, seconds, order_id, quantity, account="ACC-1", side="BUY", instrument="INS-1", **more
):
    n = next(ids)
    if cls is TradeExecution:
        more = {"trade_id": f"TX-{n}", "match_id": f"MT-{n}"} | more
    return cls(
        event_id=UUID(int=n),
        schema_version=1,
        event_ts=START + timedelta(seconds=seconds),
        source="test",
        account_id=account,
        trader_id="TRD-1",
        instrument_id=instrument,
        order_id=order_id,
        side=side,
        price="10",
        quantity=quantity,
        currency="EUR",
        exchange="SIMEU",
        order_type=more.pop("order_type", "LIMIT"),
        **more,
    )


def history(instrument="INS-1", orders=30, size=100):
    """Ordinary orders from other accounts, so there is a size baseline."""
    return [
        event(OrderNew, n, f"H-{instrument}-{n}", size, account="ACC-9", instrument=instrument)
        for n in range(orders)
    ]


def pattern(size=1000, cancel_after=3.0, filled=0, opposite=True, instrument="INS-1", at=60.0):
    """A large BUY order, an opposite execution, then the cancellation."""
    events = [event(OrderNew, at, f"BIG-{int(at)}", size, instrument=instrument)]
    if filled:
        events.append(
            event(TradeExecution, at + 0.5, f"BIG-{int(at)}", filled, instrument=instrument)
        )
    if opposite:
        events.append(
            event(TradeExecution, at + 1, f"SML-{int(at)}", 80, side="SELL", instrument=instrument)
        )
    events.append(
        event(
            OrderCancel, at + cancel_after, f"BIG-{int(at)}", size - filled, instrument=instrument
        )
    )
    return events


def detect(events, config=None):
    detector = SpoofingDetector(config)
    for item in events:
        detector.add(item)
    return detector.evaluate()


def test_the_pattern_is_detected_with_its_evidence():
    events = pattern()
    (found,) = detect(history() + events)
    assert (found.account_id, found.instrument_id, found.side) == ("ACC-1", "INS-1", "BUY")
    assert found.size_ratio == 10
    assert found.cancel_seconds == 3
    assert found.opposite_quantity == 80
    assert {e.event_id for e in (*found.order_events, *found.opposite_executions)} == {
        e.event_id for e in events
    }


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"size": 500}, 1),  # exactly five times the median
        ({"size": 499}, 0),
        ({"cancel_after": 10.0}, 1),
        ({"cancel_after": 10.001}, 0),
        ({"filled": 100}, 1),  # exactly 10% filled
        ({"filled": 101}, 0),
        ({"opposite": False}, 0),
    ],
)
def test_thresholds(changes, expected):
    assert len(detect(history() + pattern(**changes))) == expected


def test_same_side_or_other_account_executions_do_not_count():
    events = pattern(opposite=False)
    events.append(event(TradeExecution, 61, "X-1", 80))  # same side
    events.append(event(TradeExecution, 61, "X-2", 80, account="ACC-2", side="SELL"))
    events.append(event(TradeExecution, 120, "X-3", 80, side="SELL"))  # long after
    assert detect(history() + events) == []


def test_market_orders_are_never_candidates():
    events = [
        event(OrderNew, 60, "M", 1000, order_type="MARKET"),
        event(TradeExecution, 61, "S", 80, side="SELL"),
        event(OrderCancel, 61, "M", 1000, order_type="MARKET"),
    ]
    assert detect(history() + events) == []


def test_no_detection_without_enough_history():
    assert detect(history(orders=19) + pattern()) == []
    assert len(detect(history(orders=20) + pattern())) == 1


def test_an_order_enlarged_after_entry_is_judged_from_when_it_became_large():
    events = [
        event(OrderNew, 40, "G", 100),
        event(OrderModify, 60, "G", 1000),
        event(TradeExecution, 61, "S", 80, side="SELL"),
        event(OrderCancel, 63, "G", 1000),
    ]
    (found,) = detect(history() + events)
    assert found.cancel_seconds == 3


def test_arrival_order_does_not_matter():
    events = history() + pattern()
    expected = detect(events)
    for seed in range(5):
        shuffled = events[:]
        random.Random(seed).shuffle(shuffled)
        found = detect(shuffled)
        assert [d.order_id for d in found] == [d.order_id for d in expected]
        assert found[0].median_quantity == expected[0].median_quantity


def test_an_order_is_judged_only_when_its_window_has_closed_and_only_once():
    detector = SpoofingDetector()
    for item in history() + pattern():
        detector.add(item)
        detector.add(item)  # redelivery changes nothing
    closes = START + timedelta(seconds=63 + 30)
    assert detector.evaluate(closes - timedelta(milliseconds=1)) == []
    (found,) = detector.evaluate(closes)
    assert found.opposite_quantity == 80
    assert detector.evaluate() == []


def test_repetition_is_counted():
    events = history() + pattern(at=60) + pattern(at=80) + pattern(at=100)
    assert [d.prior_cycles for d in detect(events)] == [0, 1, 2]


def test_an_instrument_can_have_its_own_thresholds():
    config = SpoofingConfig(instrument_overrides={"INS-2": {"size_multiple": 20}})
    events = history() + history("INS-2") + pattern() + pattern(instrument="INS-2", at=70)
    assert [d.instrument_id for d in detect(events, config)] == ["INS-1"]


@pytest.mark.parametrize("override", [{"size_multiple": 0.5}, {"nonsense": 1}])
def test_invalid_overrides_are_refused_when_loaded(override):
    with pytest.raises(ValidationError):
        SpoofingConfig(instrument_overrides={"INS-1": override})


def test_pruning_keeps_what_is_still_needed():
    detector = SpoofingDetector()
    for item in history() + pattern(at=60):
        detector.add(item)
    detector.prune(START)
    assert len(detector.evaluate()) == 1
    detector.prune(START + timedelta(hours=1))
    assert not detector._orders and not detector._seen


def test_scripted_scenarios_in_generated_data_are_found():
    data = generate_events(FlowConfig(seed=101, duration_seconds=240, spoofing_scenarios=3))
    found = {d.order_id for d in detect(data.events)}
    for label in data.labels:
        assert found & set(label.order_ids), label.scenario_id
