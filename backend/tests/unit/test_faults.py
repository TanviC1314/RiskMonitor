import json
from collections import Counter

import pytest
from pydantic import ValidationError

from sentineltrade.common.events import parse_event, serialize_event
from sentineltrade.generator.faults import FaultConfig, FaultType, apply_faults
from sentineltrade.generator.flow import FlowConfig, generate_events


@pytest.fixture(scope="module")
def clean():
    return generate_events(FlowConfig(seed=21, duration_seconds=60))


def faulty(events, **rates):
    return apply_faults(events, FaultConfig(seed=5, **rates))


def by_fault(stream, fault):
    return [f for f in stream.faults if f.fault is fault]


def test_zero_rates_leave_the_stream_untouched(clean):
    stream = faulty(clean.events)
    assert stream.faults == []
    assert [d.value for d in stream.deliveries] == [
        json.loads(serialize_event(e)) for e in clean.events
    ]
    assert all(
        d.arrival_ts == e.event_ts for d, e in zip(stream.deliveries, clean.events, strict=True)
    )


def test_faults_are_deterministic(clean):
    rates = {"duplicate_rate": 0.05, "missing_field_rate": 0.05, "late_rate": 0.05}
    assert faulty(clean.events, **rates) == faulty(clean.events, **rates)


def test_every_delivery_is_routed_by_the_original_event(clean):
    stream = faulty(clean.events, missing_field_rate=0.2, invalid_value_rate=0.2)
    topics = {
        "trading-orders",
        "trade-executions",
        "order-cancellations",
        "market-events",
        "account-events",
    }
    assert {d.topic for d in stream.deliveries} <= topics


def test_missing_fields_are_removed_and_fail_validation(clean):
    stream = faulty(clean.events, missing_field_rate=0.3)
    records = by_fault(stream, FaultType.MISSING_FIELD)
    assert len(records) > 100
    by_id = {d.value["event_id"]: d for d in stream.deliveries}
    for record in records[:200]:
        value = by_id[record.event_id].value
        assert record.detail not in value
        with pytest.raises(ValidationError):
            parse_event(value)


def test_invalid_values_fail_validation(clean):
    stream = faulty(clean.events, invalid_value_rate=0.3)
    records = by_fault(stream, FaultType.INVALID_VALUE)
    assert len(records) > 100
    by_id = {d.value["event_id"]: d for d in stream.deliveries}
    for record in records[:200]:
        with pytest.raises(ValidationError):
            parse_event(by_id[record.event_id].value)


def test_unknown_references_are_schema_valid_but_not_in_reference_data(clean):
    stream = faulty(clean.events, unknown_reference_rate=0.3)
    records = by_fault(stream, FaultType.UNKNOWN_REFERENCE)
    assert len(records) > 100
    known = {i.instrument_id for i in clean.reference.instruments} | {
        a.account_id for a in clean.reference.accounts
    }
    by_id = {d.value["event_id"]: d for d in stream.deliveries}
    for record in records[:200]:
        value = by_id[record.event_id].value
        parse_event(value)  # passes schema validation
        assert value[record.detail] not in known


def test_duplicates_repeat_the_same_record_shortly_after(clean):
    stream = faulty(clean.events, duplicate_rate=0.2)
    records = by_fault(stream, FaultType.DUPLICATE)
    assert len(records) > 100
    assert len(stream.deliveries) == len(clean.events) + len(records)
    seen = Counter(d.value["event_id"] for d in stream.deliveries)
    assert {event_id for event_id, n in seen.items() if n > 1} == {r.event_id for r in records}
    assert max(seen.values()) == 2


def test_late_events_arrive_after_later_events(clean):
    stream = faulty(clean.events, late_rate=0.1, late_min_seconds=10, late_max_seconds=20)
    records = by_fault(stream, FaultType.LATE)
    assert len(records) > 100
    assert [d.arrival_ts for d in stream.deliveries] == sorted(
        d.arrival_ts for d in stream.deliveries
    )
    event_ts = {str(e.event_id): e.event_ts for e in clean.events}
    late_ids = {r.event_id for r in records}
    for delivery in stream.deliveries:
        delay = (delivery.arrival_ts - event_ts[delivery.value["event_id"]]).total_seconds()
        if delivery.value["event_id"] in late_ids:
            assert 10 <= delay <= 20
    # arrival order differs from event-time order
    arrival_order = [d.value["event_id"] for d in stream.deliveries]
    assert arrival_order != [str(e.event_id) for e in clean.events]


def test_fault_rates_are_roughly_respected(clean):
    stream = faulty(clean.events, duplicate_rate=0.1)
    rate = len(by_fault(stream, FaultType.DUPLICATE)) / len(clean.events)
    assert 0.07 < rate < 0.13


@pytest.mark.parametrize(
    "kwargs",
    [
        {"duplicate_rate": 1.5},
        {"missing_field_rate": -0.1},
        {"missing_field_rate": 0.6, "invalid_value_rate": 0.6},
        {"late_min_seconds": 50, "late_max_seconds": 10},
    ],
)
def test_invalid_fault_config_is_rejected(kwargs):
    with pytest.raises(ValidationError):
        FaultConfig(**kwargs)
