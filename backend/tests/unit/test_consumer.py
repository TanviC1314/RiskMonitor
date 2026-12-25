"""The consumer's ordering and failure behaviour, tested with in-memory Kafka stand-ins."""

import json

import pytest

from sentineltrade.common.events import serialize_event
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.ingestion.consumer import (
    ConsumeError,
    DeliveryError,
    IngestionService,
    with_retry,
)
from sentineltrade.ingestion.pipeline import IngestionPipeline
from sentineltrade.ingestion.sinks import NullSink, TransientError


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=41, duration_seconds=20))


class Message:
    def __init__(self, value, topic="trading-orders", offset=0, error=None):
        self._value, self._topic, self._offset, self._error = value, topic, offset, error

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def key(self):
        return b"INS-001"

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def error(self):
        return self._error


class KafkaErrorStub:
    def __init__(self, fatal):
        self._fatal = fatal

    def fatal(self):
        return self._fatal


class Log:
    """Records the order of side effects across the fakes."""

    def __init__(self):
        self.entries = []


class FakeConsumer:
    def __init__(self, log, batches):
        self.log, self.batches = log, list(batches)

    def consume(self, num_messages, timeout):
        return self.batches.pop(0) if self.batches else []

    def commit(self, asynchronous):
        self.log.entries.append("commit")


class FakeProducer:
    def __init__(self, log, fail=False):
        self.log, self.fail, self.sent = log, fail, []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, json.loads(value)))
        self.log.entries.append("dead-letter")
        on_delivery("unreachable" if self.fail else None, None)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        return 0


class FakeSink(NullSink):
    def __init__(self, log, accept_failures=0, flush_failures=0):
        self.log, self.events = log, []
        self.rejected, self.duplicates = [], []
        self.accept_failures, self.flush_failures = accept_failures, flush_failures

    def accept(self, accepted):
        if self.accept_failures:
            self.accept_failures -= 1
            raise TransientError("connection dropped")
        self.events.append(accepted.event)
        self.log.entries.append("store")

    def reject(self, rejected, failed_at):
        self.rejected.append(rejected)

    def duplicate(self, duplicate):
        self.duplicates.append(duplicate)

    def flush(self):
        if self.flush_failures:
            self.flush_failures -= 1
            raise TransientError("connection dropped")
        self.log.entries.append("flush")


def order_message(data, n=0, topic="trading-orders"):
    orders = [e for e in data.events if e.event_type == "ORDER_NEW"]
    return Message(serialize_event(orders[n]), topic=topic, offset=n)


def make_service(data, batches, *, producer_fails=False, prefix="", **sink_kwargs):
    log = Log()
    consumer = FakeConsumer(log, batches)
    producer = FakeProducer(log, fail=producer_fails)
    sink = FakeSink(log, **sink_kwargs)
    service = IngestionService(
        consumer,
        producer,
        IngestionPipeline(data.reference),
        sink,
        topic_prefix=prefix,
        sleep=lambda _: None,
    )
    return service, producer, sink, log


def test_offsets_are_committed_only_after_storing_and_dead_lettering(data):
    batch = [order_message(data, 0), Message(b"junk", offset=1), order_message(data, 1)]
    service, _, _, log = make_service(data, [batch])
    assert service.run_once() == 3
    assert log.entries == ["store", "dead-letter", "store", "flush", "commit"]


def test_stats_count_each_outcome(data):
    batch = [order_message(data, 0), order_message(data, 0), Message(b"junk")]
    service, _, _, _ = make_service(data, [batch])
    service.run_once()
    assert service.stats["accepted"] == 1
    assert service.stats["duplicate"] == 1
    assert service.stats["rejected"] == 1
    assert service.stats["rejected.MALFORMED"] == 1


def test_the_sink_is_told_about_rejections_and_duplicates(data):
    batch = [order_message(data, 0), order_message(data, 0), Message(b"junk", offset=5)]
    service, _, sink, _ = make_service(data, [batch])
    service.run_once()
    assert [r.record.offset for r in sink.rejected] == [5]
    assert len(sink.duplicates) == 1


def test_dead_letter_goes_to_the_prefixed_topic_keyed_by_source_topic(data):
    message = Message(b"junk", topic="it-trading-orders", offset=7)
    service, producer, _, _ = make_service(data, [[message]], prefix="it-")
    service.run_once()
    ((topic, key, letter),) = producer.sent
    assert topic == "it-dead-letter-events"
    assert key == b"trading-orders"
    assert letter["offset"] == 7 and letter["reason"] == "MALFORMED"


def test_empty_poll_commits_nothing(data):
    service, _, _, log = make_service(data, [])
    assert service.run_once() == 0
    assert log.entries == []


def test_transient_sink_failures_are_retried(data):
    service, _, sink, log = make_service(
        data, [[order_message(data)]], accept_failures=2, flush_failures=1
    )
    service.run_once()
    assert len(sink.events) == 1
    assert log.entries == ["store", "flush", "commit"]


def test_persistent_sink_failure_stops_without_committing(data):
    service, _, _, log = make_service(data, [[order_message(data)]], accept_failures=99)
    with pytest.raises(TransientError):
        service.run_once()
    assert "commit" not in log.entries


def test_undelivered_dead_letter_stops_without_committing(data):
    service, _, _, log = make_service(data, [[Message(b"junk")]], producer_fails=True)
    with pytest.raises(DeliveryError):
        service.run_once()
    assert "commit" not in log.entries


def test_non_fatal_consumer_errors_are_skipped_and_fatal_ones_raise(data):
    batch = [Message(None, error=KafkaErrorStub(fatal=False)), order_message(data)]
    service, _, sink, _ = make_service(data, [batch])
    assert service.run_once() == 1
    assert len(sink.events) == 1

    service, _, _, _ = make_service(data, [[Message(None, error=KafkaErrorStub(fatal=True))]])
    with pytest.raises(ConsumeError):
        service.run_once()


def test_retry_backs_off_exponentially():
    delays = []

    def always_fail():
        raise TransientError("no")

    with pytest.raises(TransientError):
        with_retry(always_fail, attempts=4, base_delay=0.5, sleep=delays.append)
    assert delays == [0.5, 1.0, 2.0]


def test_retry_does_not_swallow_other_errors():
    def broken():
        raise KeyError("bug")

    with pytest.raises(KeyError):
        with_retry(broken, sleep=lambda _: None)


class SlowJoinConsumer(FakeConsumer):
    """Assigns partitions late, and delivers records only on the poll after that."""

    def __init__(self, log, batches, clock):
        super().__init__(log, batches)
        self.clock, self.polls = clock, 0

    def subscribe(self, topics, on_assign):
        self.on_assign = on_assign

    def consume(self, num_messages, timeout):
        self.polls += 1
        self.clock[0] += 10  # every poll takes longer than the idle limit
        if self.polls == 1:
            return []
        if self.polls == 2:
            self.on_assign(self, [object()])
            return []
        return super().consume(num_messages, timeout)


def test_idle_time_is_counted_from_partition_assignment(data):
    service, _, sink, log = make_service(data, [])
    clock = [0.0]
    service.consumer = SlowJoinConsumer(log, [[order_message(data)]], clock)
    service.run(idle_exit_seconds=5, clock=lambda: clock[0])
    assert len(sink.events) == 1


def test_run_gives_up_if_no_partitions_are_ever_assigned(data):
    service, _, _, log = make_service(data, [])
    clock = [0.0]

    class NeverAssigned(SlowJoinConsumer):
        def consume(self, num_messages, timeout):
            self.clock[0] += 10
            return []

    service.consumer = NeverAssigned(log, [], clock)
    with pytest.raises(ConsumeError, match="no partitions"):
        service.run(idle_exit_seconds=5, assignment_timeout_seconds=30, clock=lambda: clock[0])
