"""Reads the trade topics, runs the rules and stores alerts.

Kafka keeps order only within one partition of one topic, so this consumer may be far ahead on one
topic and behind on another. The trade topics are co-partitioned by instrument, so partition `n`
of all three holds the same instruments. Each partition number has its own detector, whose
watermark is the slowest of the three topics, less the allowed lateness.

The detector's state is in memory. Committed offsets therefore stay well behind the watermark, and
a restarted service reads that stretch again. Alerts it has already raised are not stored twice.
"""

from __future__ import annotations

import logging
import time
from collections import Counter, deque
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from confluent_kafka import TopicPartition

from sentineltrade.common.logging import fields
from sentineltrade.detection.alerts import Alert, ScoringConfig, build_alert
from sentineltrade.detection.config import SpoofingConfig
from sentineltrade.detection.spoofing import SpoofingDetection, SpoofingDetector
from sentineltrade.ingestion.consumer import ConsumeError, consume_until_idle, with_retry
from sentineltrade.ingestion.pipeline import Accepted, IngestionPipeline, RawRecord

logger = logging.getLogger(__name__)

TRADE_TOPICS = ("trading-orders", "order-cancellations", "trade-executions")


class _Partition:
    """Detector state for one partition number across the trade topics."""

    def __init__(self, config: SpoofingConfig) -> None:
        self.detector = SpoofingDetector(config)
        self.latest: dict[str, datetime] = {}
        # per topic, (offset, event time) of records that a restart would still need
        self.offsets: dict[str, deque[tuple[int, datetime]]] = {t: deque() for t in TRADE_TOPICS}

    def watermark(self, lateness: timedelta) -> datetime | None:
        if len(self.latest) < len(TRADE_TOPICS):
            return None
        return min(self.latest.values()) - lateness


class DetectionService:
    def __init__(
        self,
        consumer,
        pipeline: IngestionPipeline,
        store,
        config: SpoofingConfig | None = None,
        scoring: ScoringConfig | None = None,
        topic_prefix: str = "",
        lateness_seconds: float = 10.0,
        batch_size: int = 500,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.consumer = consumer
        self.pipeline = pipeline  # used for the same validation and deduplication as ingestion
        self.store = store
        self.config = config or SpoofingConfig()
        self.scoring = scoring or ScoringConfig()
        self.topic_prefix = topic_prefix
        self.lateness = timedelta(seconds=lateness_seconds)
        self.batch_size = batch_size
        self.sleep = sleep
        self.stats: Counter[str] = Counter()
        self.partitions: dict[int, _Partition] = {}
        self._assigned = False

    def subscribe(self) -> None:
        def on_assign(_consumer, partitions) -> None:
            self._assigned = True
            logger.info("partitions assigned", extra=fields(partitions=len(partitions)))

        def on_revoke(_consumer, partitions) -> None:
            # the next owner rebuilds this state from the committed offsets
            for item in partitions:
                self.partitions.pop(item.partition, None)

        self.consumer.subscribe(
            [self.topic_prefix + topic for topic in TRADE_TOPICS],
            on_assign=on_assign,
            on_revoke=on_revoke,
        )

    def run(self, idle_exit_seconds: float | None = None) -> Counter[str]:
        """Consume until interrupted, or until quiet, then judge what is left."""
        self.subscribe()
        consume_until_idle(self.run_once, lambda: self._assigned, idle_exit_seconds)
        self.flush()
        return self.stats

    def run_once(self, timeout: float = 1.0) -> int:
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
            self._judge_closed_windows()
        return handled

    def flush(self) -> None:
        """Judge every cancelled order now. For the end of a finite run."""
        for partition in self.partitions.values():
            self._raise_alerts(partition.detector.evaluate())

    def _handle(self, message) -> None:
        topic = message.topic().removeprefix(self.topic_prefix)
        record = RawRecord(topic, message.partition(), message.offset(), None, message.value())
        outcome = self.pipeline.process(record)
        if not isinstance(outcome, Accepted):
            self.stats["skipped"] += 1  # invalid and duplicate records are ingestion's concern
            return
        partition = self.partitions.setdefault(message.partition(), _Partition(self.config))
        event = outcome.event
        partition.detector.add(event)
        self.pipeline.mark_processed(outcome)
        partition.latest[topic] = max(partition.latest.get(topic, event.event_ts), event.event_ts)
        partition.offsets[topic].append((message.offset(), event.event_ts))
        self.stats["events"] += 1

    def _judge_closed_windows(self) -> None:
        commit = []
        for number, partition in self.partitions.items():
            watermark = partition.watermark(self.lateness)
            if watermark is None:
                continue
            self._raise_alerts(partition.detector.evaluate(watermark))
            keep_from = watermark - partition.detector.retention
            partition.detector.prune(keep_from)
            for topic, offsets in partition.offsets.items():
                while len(offsets) > 1 and offsets[0][1] < keep_from:
                    offsets.popleft()
                if offsets:
                    commit.append(TopicPartition(self.topic_prefix + topic, number, offsets[0][0]))
        # only after the alerts above are stored
        if commit:
            self.consumer.commit(offsets=commit, asynchronous=False)

    def _save(self, alert: Alert) -> bool:
        outcome: list[bool] = []
        with_retry(lambda: outcome.append(self.store.save(alert)), sleep=self.sleep)
        return outcome[0]

    def _raise_alerts(self, detections: list[SpoofingDetection]) -> None:
        for detection in detections:
            alert = build_alert(detection, datetime.now(UTC), self.scoring)
            if not self._save(alert):
                self.stats["already_stored"] += 1
                continue
            self.stats["alerts"] += 1
            logger.info(
                "alert raised",
                extra=fields(
                    alert_id=str(alert.alert_id),
                    category=alert.category,
                    severity=alert.severity,
                    risk_score=alert.risk_score,
                ),
            )
