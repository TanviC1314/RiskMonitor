import json
from datetime import UTC, datetime, timedelta

import pytest

from sentineltrade.common.events import serialize_event, topic_for
from sentineltrade.generator.faults import FaultConfig, FaultType, apply_faults
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.ingestion.pipeline import (
    Accepted,
    DeadLetter,
    Duplicate,
    IngestionPipeline,
    RawRecord,
    Rejected,
    RejectReason,
)


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=31, duration_seconds=60))


@pytest.fixture
def pipeline(data):
    return IngestionPipeline(data.reference)


def first(data, event_type):
    return next(e for e in data.events if e.event_type == event_type)


def payload(event, **changes):
    return {**json.loads(serialize_event(event)), **changes}


def record(topic, value, offset=0, partition=0):
    if isinstance(value, dict):
        value = json.dumps(value).encode()
    return RawRecord(topic=topic, partition=partition, offset=offset, key="k", value=value)


def test_every_generated_event_is_accepted(data, pipeline):
    for offset, event in enumerate(data.events):
        outcome = pipeline.process(record(topic_for(event), serialize_event(event), offset))
        assert isinstance(outcome, Accepted), outcome
        assert not outcome.is_late
        pipeline.mark_processed(outcome)


def test_redelivery_is_a_duplicate_only_after_the_event_was_stored(data, pipeline):
    event = data.events[0]
    raw = record(topic_for(event), serialize_event(event))
    accepted = pipeline.process(raw)
    # not stored yet (for example the sink failed): a redelivery must be processed again
    assert isinstance(pipeline.process(raw), Accepted)
    pipeline.mark_processed(accepted)
    assert isinstance(pipeline.process(raw), Duplicate)


@pytest.mark.parametrize("value", [None, b"", b"not json", b"\xff\xfe", b'{"a": '])
def test_unreadable_values_are_malformed(pipeline, value):
    outcome = pipeline.process(record("trading-orders", value))
    assert isinstance(outcome, Rejected)
    assert outcome.reason is RejectReason.MALFORMED


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"quantity": -5}, RejectReason.SCHEMA_INVALID),
        ({"side": "HOLD"}, RejectReason.SCHEMA_INVALID),
        ({"account_id": "ACC-999999"}, RejectReason.UNKNOWN_ACCOUNT),
        ({"instrument_id": "INS-999"}, RejectReason.UNKNOWN_INSTRUMENT),
        ({"currency": "CHF"}, RejectReason.INSTRUMENT_MISMATCH),
        ({"exchange": "XOTHER"}, RejectReason.INSTRUMENT_MISMATCH),
        ({"trader_id": "TRD-99999"}, RejectReason.TRADER_MISMATCH),
    ],
)
def test_bad_orders_are_rejected_with_a_reason(data, pipeline, changes, reason):
    order = first(data, "ORDER_NEW")
    outcome = pipeline.process(record("trading-orders", payload(order, **changes)))
    assert isinstance(outcome, Rejected)
    assert outcome.reason is reason
    assert outcome.detail


def test_event_on_the_wrong_topic_is_rejected(data, pipeline):
    order = first(data, "ORDER_NEW")
    outcome = pipeline.process(record("trade-executions", payload(order)))
    assert outcome.reason is RejectReason.TOPIC_MISMATCH


def test_lateness_is_judged_against_newer_events_on_the_same_partition(data, pipeline):
    order = first(data, "ORDER_NEW")
    newer = payload(order, event_ts="2026-01-15T10:00:00Z")

    def make(seconds_before, n):
        stamp = datetime(2026, 1, 15, 10, 0, tzinfo=UTC) - timedelta(seconds=seconds_before)
        return payload(
            order, event_ts=stamp.isoformat(), event_id=f"00000000-0000-4000-8000-{n:012d}"
        )

    pipeline.mark_processed(pipeline.process(record("trading-orders", newer)))
    assert not pipeline.process(record("trading-orders", make(10, 1))).is_late  # at the limit
    assert pipeline.process(record("trading-orders", make(11, 2))).is_late
    # another partition has its own watermark
    assert not pipeline.process(record("trading-orders", make(600, 3), partition=1)).is_late


def test_dedup_memory_is_bounded(data):
    pipeline = IngestionPipeline(data.reference, dedup_capacity=2)
    orders = [e for e in data.events if e.event_type == "ORDER_NEW"][:3]
    records = [record("trading-orders", serialize_event(o)) for o in orders]
    for raw in records:
        pipeline.mark_processed(pipeline.process(raw))
    assert isinstance(pipeline.process(records[0]), Accepted)  # oldest id was evicted
    assert isinstance(pipeline.process(records[2]), Duplicate)


def test_dead_letter_keeps_the_original_record_and_position(pipeline):
    raw = RawRecord("trading-orders", 3, 42, "INS-001", b"oops")
    letter = DeadLetter.from_rejected(pipeline.process(raw), datetime(2026, 1, 1, tzinfo=UTC))
    assert (letter.source_topic, letter.partition, letter.offset) == ("trading-orders", 3, 42)
    assert letter.value == "oops"
    assert DeadLetter.model_validate_json(letter.model_dump_json()) == letter


def test_outcomes_reconcile_with_the_injected_faults(data):
    """Every injected fault is caught, and nothing else is rejected."""
    stream = apply_faults(
        data.events,
        FaultConfig(
            seed=3,
            missing_field_rate=0.05,
            invalid_value_rate=0.05,
            unknown_reference_rate=0.05,
            duplicate_rate=0.05,
            late_rate=0.05,
        ),
    )
    pipeline = IngestionPipeline(data.reference)
    accepted, rejected, duplicates = [], [], []
    for offset, delivery in enumerate(stream.deliveries):
        outcome = pipeline.process(record(delivery.topic, delivery.value, offset))
        if isinstance(outcome, Accepted):
            pipeline.mark_processed(outcome)
            accepted.append(outcome)
        elif isinstance(outcome, Rejected):
            rejected.append(json.loads(outcome.record.value)["event_id"])
        else:
            duplicates.append(str(outcome.event.event_id))

    by_fault = {f: {r.event_id for r in stream.faults if r.fault is f} for f in FaultType}
    corrupted = (
        by_fault[FaultType.MISSING_FIELD]
        | by_fault[FaultType.INVALID_VALUE]
        | by_fault[FaultType.UNKNOWN_REFERENCE]
    )
    assert set(rejected) == corrupted
    assert set(duplicates) == by_fault[FaultType.DUPLICATE] - corrupted
    assert {str(a.event.event_id) for a in accepted} == {
        str(e.event_id) for e in data.events
    } - corrupted
    flagged_late = {str(a.event.event_id) for a in accepted if a.is_late}
    assert flagged_late and flagged_late <= by_fault[FaultType.LATE]
    assert len(accepted) + len(rejected) + len(duplicates) == len(stream.deliveries)
