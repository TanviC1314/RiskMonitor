"""Publishes a generated run to Kafka, optionally at a chosen speed and with bursts.

    python -m sentineltrade.generator.replay data/demo/events.jsonl --speed 10 --burst 60:20:5

Records are sent in file order, which is arrival order, so late and duplicate records reach
Kafka exactly as the generator arranged them.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from sentineltrade.common.kafka import bootstrap_servers, producer_config
from sentineltrade.common.logging import configure_logging, fields
from sentineltrade.generator.faults import Delivery

logger = logging.getLogger(__name__)


class ReplayError(RuntimeError):
    """Raised when records could not be delivered to Kafka."""


@dataclass(frozen=True)
class Burst:
    """For `duration` seconds of recorded time from `start`, send `factor` times faster."""

    start: float
    duration: float
    factor: float

    def __post_init__(self) -> None:
        if self.start < 0 or self.duration <= 0 or self.factor <= 0:
            raise ValueError("a burst needs start >= 0, duration > 0 and factor > 0")

    @classmethod
    def parse(cls, text: str) -> Burst:
        try:
            start, duration, factor = (float(part) for part in text.split(":"))
        except ValueError as error:
            raise ValueError(f"burst must look like START:DURATION:FACTOR, got {text!r}") from error
        return cls(start, duration, factor)


def paced(
    deliveries: Iterable[Delivery], speed: float, bursts: Sequence[Burst] = ()
) -> Iterator[tuple[float, Delivery]]:
    """Yield each delivery with the number of seconds after the start at which to send it.

    `speed` is a multiple of recorded time: 1 is real time, 10 is ten times faster, and 0 sends
    everything immediately.
    """
    if speed < 0:
        raise ValueError("speed must not be negative")
    first = previous = None
    send_at = 0.0
    for delivery in deliveries:
        if first is None:
            first = previous = delivery.arrival_ts
        if speed > 0:
            offset = (delivery.arrival_ts - first).total_seconds()
            gap = (delivery.arrival_ts - previous).total_seconds() / speed
            for burst in bursts:
                if burst.start <= offset < burst.start + burst.duration:
                    gap /= burst.factor
            send_at += max(0.0, gap)
        previous = delivery.arrival_ts
        yield send_at, delivery


def read_deliveries(path: Path) -> Iterator[Delivery]:
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                yield Delivery.model_validate_json(line)


def replay(
    deliveries: Iterable[Delivery],
    producer,
    speed: float = 0.0,
    bursts: Sequence[Burst] = (),
    topic_prefix: str = "",
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Send every delivery and wait for the broker to acknowledge them. Returns the count."""
    failures: list[str] = []

    def on_delivery(error, _message) -> None:
        if error is not None:
            failures.append(str(error))

    started = clock()
    sent = 0
    for send_at, delivery in paced(deliveries, speed, bursts):
        wait = started + send_at - clock()
        if wait > 0:
            sleep(wait)
        value = json.dumps(delivery.value, separators=(",", ":")).encode()
        while True:
            try:
                producer.produce(
                    topic_prefix + delivery.topic,
                    key=delivery.key.encode(),
                    value=value,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:  # local queue is full: let deliveries complete, then retry
                producer.poll(0.5)
        producer.poll(0)
        sent += 1

    undelivered = producer.flush(30)
    if failures or undelivered:
        first = failures[0] if failures else "timed out"
        raise ReplayError(f"{len(failures) + undelivered} of {sent} records not delivered: {first}")
    return sent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m sentineltrade.generator.replay",
        description="Publish a generated events.jsonl file to Kafka.",
    )
    parser.add_argument("events", type=Path, help="events.jsonl written by the generator")
    parser.add_argument("--speed", type=float, default=0.0, help="0 = as fast as possible")
    parser.add_argument(
        "--burst",
        type=Burst.parse,
        action="append",
        default=[],
        metavar="START:DURATION:FACTOR",
        help="speed up a window of recorded time (needs --speed above 0); repeatable",
    )
    parser.add_argument("--topic-prefix", default="")
    parser.add_argument("--bootstrap-servers", default=None)
    args = parser.parse_args(argv)
    if args.burst and args.speed == 0:
        parser.error("--burst has no effect when --speed is 0")

    from confluent_kafka import Producer

    configure_logging()
    servers = args.bootstrap_servers or bootstrap_servers()
    producer = Producer(producer_config(servers))
    started = time.monotonic()
    sent = replay(read_deliveries(args.events), producer, args.speed, args.burst, args.topic_prefix)
    elapsed = time.monotonic() - started
    logger.info("replay finished", extra=fields(records=sent, seconds=round(elapsed, 2)))
    print(f"published {sent} records to {servers}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
