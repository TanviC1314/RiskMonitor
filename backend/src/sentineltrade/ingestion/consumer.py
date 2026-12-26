"""Consumes event topics, stores accepted events and dead-letters rejected ones.

The sink is told about every outcome, so a database sink can record dead letters and counts.

Delivery is at-least-once. Offsets are committed only after the sink and the dead-letter
producer have both confirmed the batch, so a crash causes redelivery, never loss.
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime

from sentineltrade.common.kafka import DEAD_LETTER_TOPIC, EVENT_TOPICS
from sentineltrade.common.logging import fields
from sentineltrade.ingestion.pipeline import (
    Accepted,
    DeadLetter,
    IngestionPipeline,
    RawRecord,
    Rejected,
)
from sentineltrade.ingestion.sinks import Sink, TransientError

logger = logging.getLogger(__name__)


class DeliveryError(RuntimeError):
    """A dead letter could not be written, so the batch must not be committed."""


class ConsumeError(RuntimeError):
    """The Kafka consumer reported an error it cannot recover from."""


def with_retry(
    action: Callable[[], None],
    attempts: int = 5,
    base_delay: float = 0.2,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Run `action`, backing off exponentially on `TransientError`."""
    for attempt in range(1, attempts + 1):
        try:
            action()
            return
        except TransientError as error:
            if attempt == attempts:
                raise
            delay = base_delay * 2 ** (attempt - 1)
            logger.warning(
                "transient failure, retrying",
                extra=fields(attempt=attempt, delay_seconds=delay, error=str(error)),
            )
            sleep(delay)


def consume_until_idle(
    run_once: Callable[[], int],
    is_assigned: Callable[[], bool],
    idle_exit_seconds: float | None,
    assignment_timeout_seconds: float = 60.0,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Call `run_once` until interrupted, or until quiet for `idle_exit_seconds` if given."""
    started = clock()
    quiet_since = None  # set once partitions are assigned; joining a group takes a while
    while True:
        handled = run_once()
        now = clock()
        if handled or (quiet_since is None and is_assigned()):
            quiet_since = now
        if idle_exit_seconds is None or handled:
            continue
        if quiet_since is None:
            if now - started >= assignment_timeout_seconds:
                raise ConsumeError("no partitions were assigned; is the broker reachable?")
        elif now - quiet_since >= idle_exit_seconds:
            return


class IngestionService:
    def __init__(
        self,
        consumer,
        producer,
        pipeline: IngestionPipeline,
        sink: Sink,
        topic_prefix: str = "",
        batch_size: int = 500,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.consumer = consumer
        self.producer = producer
        self.pipeline = pipeline
        self.sink = sink
        self.topic_prefix = topic_prefix
        self.batch_size = batch_size
        self.sleep = sleep
        self.stats: Counter[str] = Counter()
        self._delivery_failures: list[str] = []
        self._assigned = False

    def subscribe(self) -> None:
        def on_assign(_consumer, partitions) -> None:
            self._assigned = True
            logger.info("partitions assigned", extra=fields(partitions=len(partitions)))

        self.consumer.subscribe(
            [self.topic_prefix + topic for topic in EVENT_TOPICS], on_assign=on_assign
        )

    def run(
        self,
        idle_exit_seconds: float | None = None,
        assignment_timeout_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> Counter[str]:
        """Consume until interrupted, or until idle for `idle_exit_seconds` if given."""
        self.subscribe()
        consume_until_idle(
            self.run_once,
            lambda: self._assigned,
            idle_exit_seconds,
            assignment_timeout_seconds,
            clock,
        )
        return self.stats

    def run_once(self, timeout: float = 1.0) -> int:
        """Handle one batch and commit it. Returns the number of records handled."""
        messages = self.consumer.consume(num_messages=self.batch_size, timeout=timeout)
        handled = 0
        for message in messages:
            error = message.error()
            if error is not None:
                if error.fatal():
                    raise ConsumeError(str(error))
                logger.warning("consumer error", extra=fields(error=str(error)))
                continue
            self._handle(message)
            handled += 1
        if handled:
            self._commit()
        return handled

    def _handle(self, message) -> None:
        key = message.key()
        record = RawRecord(
            topic=message.topic().removeprefix(self.topic_prefix),
            partition=message.partition(),
            offset=message.offset(),
            key=None if key is None else key.decode(errors="replace"),
            value=message.value(),
        )
        outcome = self.pipeline.process(record)
        if isinstance(outcome, Accepted):
            with_retry(lambda: self.sink.accept(outcome), sleep=self.sleep)
            self.pipeline.mark_processed(outcome)
            self.stats["accepted"] += 1
            self.stats["late"] += outcome.is_late
        elif isinstance(outcome, Rejected):
            self._dead_letter(outcome)
            self.stats["rejected"] += 1
            self.stats[f"rejected.{outcome.reason}"] += 1
        else:
            self.sink.duplicate(outcome)
            self.stats["duplicate"] += 1

    def _dead_letter(self, rejected: Rejected) -> None:
        letter = DeadLetter.from_rejected(rejected, datetime.now(UTC))
        self.sink.reject(rejected, letter.failed_at)

        def on_delivery(error, _message) -> None:
            if error is not None:
                self._delivery_failures.append(str(error))

        while True:
            try:
                self.producer.produce(
                    self.topic_prefix + DEAD_LETTER_TOPIC,
                    key=rejected.record.topic.encode(),
                    value=letter.model_dump_json().encode(),
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                self.producer.poll(0.5)
        self.producer.poll(0)
        logger.info(
            "record dead-lettered",
            extra=fields(
                reason=rejected.reason,
                topic=rejected.record.topic,
                partition=rejected.record.partition,
                offset=rejected.record.offset,
            ),
        )

    def _commit(self) -> None:
        with_retry(self.sink.flush, sleep=self.sleep)
        undelivered = self.producer.flush(30)
        if undelivered or self._delivery_failures:
            raise DeliveryError(
                f"dead letters not delivered: {self._delivery_failures[:1] or undelivered}"
            )
        self.consumer.commit(asynchronous=False)
