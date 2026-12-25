"""Producer and ingestion consumer against a real Kafka broker.

    docker compose up -d --wait kafka kafka-init
    pytest -m integration

Each test creates its own prefixed topics and deletes them afterwards. An unreachable broker
fails the tests rather than skipping them.
"""

import json
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from sqlalchemy import select

from sentineltrade.common.kafka import (
    DEAD_LETTER_TOPIC,
    EVENT_TOPICS,
    bootstrap_servers,
    consumer_config,
    producer_config,
)
from sentineltrade.db.reference import load_reference
from sentineltrade.db.schema import account_event, dead_letter_event, market_event, trading_event
from sentineltrade.generator.faults import FaultConfig, FaultType, apply_faults
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.generator.replay import replay
from sentineltrade.ingestion.consumer import IngestionService
from sentineltrade.ingestion.pipeline import DeadLetter, IngestionPipeline
from sentineltrade.ingestion.postgres import PostgresSink
from sentineltrade.ingestion.sinks import NullSink

pytestmark = pytest.mark.integration

PARTITIONS = {topic: 6 for topic in EVENT_TOPICS} | {"account-events": 3, DEAD_LETTER_TOPIC: 3}


@pytest.fixture(scope="module")
def admin():
    client = AdminClient({"bootstrap.servers": bootstrap_servers()})
    client.list_topics(timeout=15)  # raises if the broker cannot be reached
    return client


@pytest.fixture
def prefix(admin):
    prefix = f"it-{uuid.uuid4().hex[:8]}-"
    topics = [NewTopic(prefix + name, count, 1) for name, count in PARTITIONS.items()]
    for future in admin.create_topics(topics).values():
        future.result(timeout=30)
    deadline = time.monotonic() + 30
    wanted = {t.topic for t in topics}
    while not wanted <= set(admin.list_topics(timeout=10).topics):
        assert time.monotonic() < deadline, "topics did not appear"
        time.sleep(0.2)
    yield prefix
    for future in admin.delete_topics([t.topic for t in topics]).values():
        future.result(timeout=30)


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=51, duration_seconds=60, spoofing_scenarios=0))


class ListSink(NullSink):
    def __init__(self, fail_on_flush=False):
        self.accepted = []
        self.fail_on_flush = fail_on_flush

    def accept(self, accepted):
        self.accepted.append(accepted)

    def flush(self):
        if self.fail_on_flush:
            raise RuntimeError("simulated crash before the offset commit")


def publish(deliveries, prefix):
    return replay(deliveries, Producer(producer_config()), topic_prefix=prefix)


def ingest(data, prefix, group, sink):
    consumer = Consumer(consumer_config(group))
    service = IngestionService(
        consumer,
        Producer(producer_config()),
        IngestionPipeline(data.reference),
        sink,
        topic_prefix=prefix,
    )
    try:
        return service.run(idle_exit_seconds=5)
    finally:
        consumer.close()


def read_topic(topic, expected):
    consumer = Consumer(consumer_config(f"reader-{uuid.uuid4().hex}"))
    consumer.subscribe([topic])
    messages = []
    deadline = time.monotonic() + 30
    try:
        while len(messages) < expected and time.monotonic() < deadline:
            messages += [m for m in consumer.consume(500, timeout=1.0) if m.error() is None]
    finally:
        consumer.close()
    return messages


def test_faulty_stream_is_reconciled_through_kafka(data, prefix):
    stream = apply_faults(
        data.events,
        FaultConfig(
            seed=9,
            missing_field_rate=0.03,
            invalid_value_rate=0.03,
            unknown_reference_rate=0.03,
            duplicate_rate=0.03,
            late_rate=0.03,
        ),
    )
    publish(stream.deliveries, prefix)
    sink = ListSink()
    stats = ingest(data, prefix, f"{prefix}group", sink)

    by_fault = {f: {r.event_id for r in stream.faults if r.fault is f} for f in FaultType}
    corrupted = (
        by_fault[FaultType.MISSING_FIELD]
        | by_fault[FaultType.INVALID_VALUE]
        | by_fault[FaultType.UNKNOWN_REFERENCE]
    )
    all_ids = {str(e.event_id) for e in data.events}
    accepted_ids = [str(a.event.event_id) for a in sink.accepted]
    assert len(accepted_ids) == len(set(accepted_ids)), "an event was stored twice"
    assert set(accepted_ids) == all_ids - corrupted
    assert stats["accepted"] + stats["rejected"] + stats["duplicate"] == len(stream.deliveries)
    assert {str(a.event.event_id) for a in sink.accepted if a.is_late} <= by_fault[FaultType.LATE]

    letters = [
        DeadLetter.model_validate_json(m.value())
        for m in read_topic(prefix + DEAD_LETTER_TOPIC, stats["rejected"])
    ]
    assert len(letters) == stats["rejected"]
    assert {json.loads(letter.value)["event_id"] for letter in letters} == corrupted


def test_a_restarted_consumer_resumes_from_the_committed_offsets(data, prefix):
    deliveries = apply_faults(data.events).deliveries
    half = len(deliveries) // 2
    group = f"{prefix}group"

    publish(deliveries[:half], prefix)
    first = ListSink()
    ingest(data, prefix, group, first)
    publish(deliveries[half:], prefix)
    second = ListSink()
    ingest(data, prefix, group, second)

    assert len(first.accepted) == half
    assert len(second.accepted) == len(deliveries) - half
    assert not {a.event.event_id for a in first.accepted} & {
        a.event.event_id for a in second.accepted
    }


def test_nothing_is_lost_if_the_consumer_dies_before_committing(data, prefix):
    deliveries = apply_faults(data.events).deliveries[:300]
    group = f"{prefix}group"
    publish(deliveries, prefix)

    with pytest.raises(RuntimeError, match="simulated crash"):
        ingest(data, prefix, group, ListSink(fail_on_flush=True))
    recovered = ListSink()
    ingest(data, prefix, group, recovered)

    assert {str(a.event.event_id) for a in recovered.accepted} == {
        d.value["event_id"] for d in deliveries
    }


def test_an_instrument_lands_on_the_same_partition_in_every_topic(data, prefix):
    deliveries = apply_faults(data.events).deliveries
    publish(deliveries, prefix)

    partitions: dict[str, set[int]] = {}
    for topic in ("trading-orders", "order-cancellations", "trade-executions", "market-events"):
        expected = sum(d.topic == topic for d in deliveries)
        for message in read_topic(prefix + topic, expected):
            partitions.setdefault(message.key().decode(), set()).add(message.partition())

    assert len(partitions) == len(data.reference.instruments)
    assert all(len(found) == 1 for found in partitions.values()), partitions


def test_the_compose_topics_match_the_design(admin):
    topics = admin.list_topics(timeout=10).topics
    for name, partitions in PARTITIONS.items():
        assert name in topics, f"{name} missing; run the kafka-init service"
        assert len(topics[name].partitions) == partitions
    assert "surveillance-alerts" in topics


class CrashAfterStoring(PostgresSink):
    """Commits the batch to the database, then dies before the Kafka offsets are committed."""

    def flush(self):
        super().flush()
        raise RuntimeError("simulated crash before the offset commit")


def test_redelivered_records_are_not_stored_twice_in_postgresql(data, prefix, engine):
    stream = apply_faults(data.events, FaultConfig(seed=3, invalid_value_rate=0.05))
    group = f"{prefix}group"
    load_reference(engine, data.reference)
    publish(stream.deliveries, prefix)

    with pytest.raises(RuntimeError, match="simulated crash"):
        ingest(data, prefix, group, CrashAfterStoring(engine, group))
    second = PostgresSink(engine, group)
    stats = ingest(data, prefix, group, second)

    with engine.connect() as connection:
        stored = [
            str(event_id)
            for table in (trading_event, market_event, account_event)
            for event_id in connection.scalars(select(table.c.event_id))
        ]
        letters = connection.execute(select(dead_letter_event)).all()
    assert second.already_stored > 0, "the crash should have caused a redelivery"
    assert len(stored) == len(set(stored))
    assert set(stored) == {str(e.event_id) for e in data.events} - {
        f.event_id for f in stream.faults
    }
    assert len(letters) == len(stream.faults)
    assert stats["rejected"] <= len(stream.faults)
