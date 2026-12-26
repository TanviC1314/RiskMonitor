"""The detection service against in-memory stand-ins for Kafka and the alert store."""

from collections import defaultdict

import pytest

from sentineltrade.common.events import serialize_event, topic_for
from sentineltrade.detection.alerts import build_alert
from sentineltrade.detection.service import TRADE_TOPICS, DetectionService
from sentineltrade.detection.spoofing import SpoofingDetector
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.ingestion.pipeline import IngestionPipeline


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=101, duration_seconds=900, spoofing_scenarios=4))


@pytest.fixture(scope="module")
def offline(data):
    """Alerts from all events at once, with no streaming concerns."""
    detector = SpoofingDetector()
    for event in data.events:
        detector.add(event)
    built = [build_alert(d, event_ts) for d, event_ts in _timed(detector.evaluate())]
    assert built, "the data must contain something to find"
    return {a.alert_id: a.risk_score for a in built}


def _timed(detections):
    return [(d, d.cancelled_at) for d in detections]


class Message:
    def __init__(self, topic, partition, offset, value):
        self._topic, self._partition, self._offset, self._value = topic, partition, offset, value

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value

    def error(self):
        return None


def logs(data):
    """The trade topics as Kafka would hold them: per topic and partition, in event order."""
    instruments = sorted(i.instrument_id for i in data.reference.instruments)
    partitions = defaultdict(list)
    for event in data.events:
        topic = topic_for(event)
        if topic not in TRADE_TOPICS:
            continue
        number = instruments.index(event.instrument_id) % 3
        log = partitions[(topic, number)]
        log.append(Message(topic, number, len(log), serialize_event(event)))
    return partitions


class FakeConsumer:
    def __init__(self, batches):
        self.batches, self.committed = list(batches), {}

    def consume(self, num_messages, timeout):
        return self.batches.pop(0) if self.batches else []

    def commit(self, offsets, asynchronous):
        self.committed.update({(o.topic, o.partition): o.offset for o in offsets})


class FakeStore:
    def __init__(self):
        self.alerts = {}

    def save(self, alert):
        if alert.alert_id in self.alerts:
            return False
        self.alerts[alert.alert_id] = alert
        return True

    def scores(self):
        return {key: alert.risk_score for key, alert in self.alerts.items()}


def interleaved(partitions, size=200):
    """Batches that advance through every partition together, as when consuming live."""
    messages = sorted(
        (m for log in partitions.values() for m in log),
        key=lambda m: m.value().split(b'"event_ts":"')[1][:30],
    )
    return [messages[i : i + size] for i in range(0, len(messages), size)]


def one_topic_at_a_time(partitions, size=200):
    """Batches that drain one topic completely before touching the next."""
    batches = []
    for topic in TRADE_TOPICS:
        for (name, _), log in sorted(partitions.items()):
            if name == topic:
                batches += [log[i : i + size] for i in range(0, len(log), size)]
    return batches


def service_for(data, batches, store):
    consumer = FakeConsumer(batches)
    return DetectionService(consumer, IngestionPipeline(data.reference), store), consumer


def drain(service):
    while service.consumer.batches:
        service.run_once()


@pytest.mark.parametrize("arrange", [interleaved, one_topic_at_a_time])
def test_streaming_finds_exactly_what_offline_finds(data, offline, arrange):
    store = FakeStore()
    service, _ = service_for(data, arrange(logs(data)), store)
    drain(service)
    service.flush()
    assert store.scores() == offline


def test_alerts_are_raised_while_streaming_not_only_at_the_end(data, offline):
    store = FakeStore()
    service, _ = service_for(data, interleaved(logs(data)), store)
    drain(service)
    assert store.alerts
    assert set(store.alerts) <= set(offline)


def test_offsets_trail_the_watermark_and_a_restart_adds_no_duplicates(data, offline):
    partitions = logs(data)
    batches = interleaved(partitions)
    store = FakeStore()
    service, consumer = service_for(data, batches[: len(batches) * 2 // 3], store)
    drain(service)

    assert consumer.committed, "something should have been committed"
    total = {(topic, number): len(log) for (topic, number), log in partitions.items()}
    assert any(offset > 0 for offset in consumer.committed.values())
    assert all(offset < total[key] * 2 // 3 + 200 for key, offset in consumer.committed.items())

    # the process dies here; its replacement starts from the committed offsets
    remaining = {
        key: [m for m in log if m.offset() >= consumer.committed.get(key, 0)]
        for key, log in partitions.items()
    }
    restarted, _ = service_for(data, interleaved(remaining), store)
    drain(restarted)
    restarted.flush()
    assert set(store.alerts) == set(offline)


def test_nothing_is_judged_until_every_trade_topic_has_reported(data):
    partitions = logs(data)
    only_orders = [log for (topic, _), log in partitions.items() if topic != "trade-executions"]
    store = FakeStore()
    service, consumer = service_for(data, only_orders, store)
    drain(service)
    assert store.alerts == {} and consumer.committed == {}
