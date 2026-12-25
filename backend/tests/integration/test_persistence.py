"""The PostgreSQL sink: what is stored, and that redelivery never stores it twice."""

from datetime import UTC, datetime

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

from sentineltrade.common.events import parse_event, serialize_event, topic_for
from sentineltrade.db.reference import load_reference
from sentineltrade.db.schema import (
    account_event,
    dead_letter_event,
    ingestion_run,
    market_event,
    trading_event,
)
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.ingestion.pipeline import IngestionPipeline, RawRecord
from sentineltrade.ingestion.postgres import PostgresSink
from sentineltrade.ingestion.sinks import TransientError

pytestmark = pytest.mark.integration

EVENT_TABLES = (trading_event, market_event, account_event)


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=61, duration_seconds=30))


@pytest.fixture
def loaded(engine, data):
    load_reference(engine, data.reference)
    return engine


def records(data):
    return [
        RawRecord(topic_for(event), 0, offset, "key", serialize_event(event))
        for offset, event in enumerate(data.events)
    ]


def deliver(data, sink, raw_records):
    """What the consumer does, without Kafka. A fresh pipeline has no memory of earlier runs."""
    pipeline = IngestionPipeline(data.reference)
    for record in raw_records:
        outcome = pipeline.process(record)
        if hasattr(outcome, "reason"):
            sink.reject(outcome, datetime.now(UTC))
        elif hasattr(outcome, "ingested_at"):
            sink.accept(outcome)
            pipeline.mark_processed(outcome)
        else:
            sink.duplicate(outcome)
    sink.flush()


def rows(engine, table):
    with engine.connect() as connection:
        return connection.execute(select(table)).mappings().all()


def stored_events(engine):
    return [row for table in EVENT_TABLES for row in rows(engine, table)]


def run_row(engine, sink):
    with engine.connect() as connection:
        query = select(ingestion_run).where(ingestion_run.c.run_id == sink.run_id)
        return connection.execute(query).mappings().one()


def test_every_event_is_stored_with_its_lineage(loaded, data):
    sink = PostgresSink(loaded, consumer_group="test")
    deliver(data, sink, records(data))

    stored = stored_events(loaded)
    by_id = {row["event_id"]: row for row in stored}
    assert len(stored) == len(data.events)
    for offset, event in enumerate(data.events):
        row = by_id[event.event_id]
        assert parse_event(row["payload"]) == event
        assert (row["kafka_topic"], row["kafka_offset"]) == (topic_for(event), offset)
        assert row["ingestion_run_id"] == sink.run_id
        assert row["event_ts"] == event.event_ts
    assert run_row(loaded, sink)["accepted"] == len(data.events)


def test_redelivery_after_a_restart_stores_nothing_twice(loaded, data):
    first = PostgresSink(loaded, consumer_group="test")
    deliver(data, first, records(data))
    second = PostgresSink(loaded, consumer_group="test")
    deliver(data, second, records(data))

    assert len(stored_events(loaded)) == len(data.events)
    assert (second.stored, second.already_stored) == (0, len(data.events))
    assert run_row(loaded, second)["accepted"] == 0
    assert run_row(loaded, second)["duplicates"] == len(data.events)


def test_hostile_rejected_records_are_stored_once(loaded, data):
    hostile = [
        RawRecord("trading-orders", 0, 1, "k\x00ey", b"not json \x00\xff"),
        RawRecord("trading-orders", 0, 2, None, b'{"event_type":"ORDER_NEW","a\\u0000b":1}'),
        RawRecord("trading-orders", 0, 3, None, None),
    ]
    sink = PostgresSink(loaded, consumer_group="test")
    deliver(data, sink, hostile)
    deliver(data, sink, hostile)

    letters = sorted(rows(loaded, dead_letter_event), key=lambda row: row["kafka_offset"])
    assert [row["kafka_offset"] for row in letters] == [1, 2, 3]
    assert letters[0]["record_key"] == "k\ufffdey"
    assert letters[2]["record_value"] is None
    assert run_row(loaded, sink)["rejected"] == 3


class FlakyEngine:
    def __init__(self, engine):
        self.engine, self.failures = engine, 0

    def begin(self):
        if self.failures:
            self.failures -= 1
            raise OperationalError("INSERT", {"secret": "value"}, Exception("connection dropped"))
        return self.engine.begin()


def test_a_failed_flush_keeps_the_batch_for_the_retry(loaded, data):
    flaky = FlakyEngine(loaded)
    sink = PostgresSink(flaky, consumer_group="test")
    pipeline = IngestionPipeline(data.reference)
    sink.accept(pipeline.process(records(data)[0]))

    flaky.failures = 1
    with pytest.raises(TransientError) as failure:
        sink.flush()
    assert "value" not in str(failure.value)  # SQL parameters must not reach the logs
    sink.flush()

    with loaded.connect() as connection:
        total = sum(
            connection.scalar(select(func.count()).select_from(table)) for table in EVENT_TABLES
        )
    assert total == 1
