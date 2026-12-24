from datetime import UTC, datetime, timedelta

import pytest

from sentineltrade.generator.faults import Delivery
from sentineltrade.generator.replay import Burst, ReplayError, paced, replay

T0 = datetime(2026, 1, 15, 9, 0, tzinfo=UTC)


def deliveries(*offsets):
    return [
        Delivery(
            arrival_ts=T0 + timedelta(seconds=s),
            topic="trading-orders",
            key="INS-001",
            value={"n": s},
        )
        for s in offsets
    ]


class FakeProducer:
    def __init__(self, fail=False, full_times=0, undelivered=0):
        self.sent = []
        self.fail = fail
        self.full_times = full_times
        self.undelivered = undelivered
        self.polls = 0

    def produce(self, topic, key, value, on_delivery):
        if self.full_times:
            self.full_times -= 1
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        on_delivery("broker said no" if self.fail else None, None)

    def poll(self, timeout):
        self.polls += 1

    def flush(self, timeout):
        return self.undelivered


def times(speed, bursts=()):
    return [t for t, _ in paced(deliveries(0, 1, 2, 3, 4), speed, bursts)]


def test_zero_speed_sends_immediately():
    assert times(0) == [0, 0, 0, 0, 0]


def test_speed_scales_recorded_gaps():
    assert times(1) == [0, 1, 2, 3, 4]
    assert times(2) == [0, 0.5, 1.0, 1.5, 2.0]


def test_burst_compresses_only_its_window():
    assert times(1, [Burst(start=2, duration=2, factor=10)]) == pytest.approx([0, 1, 1.1, 1.2, 2.2])


def test_burst_parsing():
    assert Burst.parse("60:20:5") == Burst(60, 20, 5)
    for bad in ("60:20", "a:b:c", "0:0:5", "-1:5:2", "1:5:0"):
        with pytest.raises(ValueError):
            Burst.parse(bad)


def test_negative_speed_is_rejected():
    with pytest.raises(ValueError):
        times(-1)


def test_replay_sends_in_order_with_key_prefix_and_compact_json():
    producer = FakeProducer()
    assert replay(deliveries(0, 1), producer, topic_prefix="it-") == 2
    assert producer.sent == [
        ("it-trading-orders", b"INS-001", b'{"n":0}'),
        ("it-trading-orders", b"INS-001", b'{"n":1}'),
    ]


def test_replay_waits_until_each_send_time():
    now = [100.0]
    slept = []

    def sleep(seconds):
        slept.append(seconds)
        now[0] += seconds

    replay(deliveries(0, 2, 3), FakeProducer(), speed=1, clock=lambda: now[0], sleep=sleep)
    assert slept == [2.0, 1.0]


def test_replay_retries_when_the_local_queue_is_full():
    producer = FakeProducer(full_times=2)
    assert replay(deliveries(0), producer) == 1
    assert len(producer.sent) == 1


@pytest.mark.parametrize("producer", [FakeProducer(fail=True), FakeProducer(undelivered=1)])
def test_replay_fails_loudly_when_records_are_not_delivered(producer):
    with pytest.raises(ReplayError):
        replay(deliveries(0), producer)
