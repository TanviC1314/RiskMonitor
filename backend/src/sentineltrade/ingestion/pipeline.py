"""Decides what happens to each raw record: accept, reject or drop as a duplicate.

This module has no Kafka or database dependency, so every rule is unit-testable.

Deduplication state is held in memory and is therefore lost on restart. Once events are stored
in PostgreSQL (Milestone 4) a unique constraint on `event_id` becomes the authority.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, ValidationError

from sentineltrade.common.events import (
    AccountActivity,
    Event,
    MarketPrice,
    OrderCancel,
    OrderModify,
    OrderNew,
    TradeExecution,
    parse_event,
    topic_for,
)
from sentineltrade.generator.reference import ReferenceData

_ORDER_EVENTS = (OrderNew, OrderModify, OrderCancel, TradeExecution)


class RejectReason(StrEnum):
    MALFORMED = "MALFORMED"
    SCHEMA_INVALID = "SCHEMA_INVALID"
    TOPIC_MISMATCH = "TOPIC_MISMATCH"
    UNKNOWN_ACCOUNT = "UNKNOWN_ACCOUNT"
    UNKNOWN_INSTRUMENT = "UNKNOWN_INSTRUMENT"
    INSTRUMENT_MISMATCH = "INSTRUMENT_MISMATCH"
    TRADER_MISMATCH = "TRADER_MISMATCH"


@dataclass(frozen=True)
class RawRecord:
    topic: str  # logical topic name, without any deployment prefix
    partition: int
    offset: int
    key: str | None
    value: bytes | None


@dataclass(frozen=True)
class Accepted:
    record: RawRecord
    event: Event
    is_late: bool
    ingested_at: datetime


@dataclass(frozen=True)
class Rejected:
    record: RawRecord
    reason: RejectReason
    detail: str


@dataclass(frozen=True)
class Duplicate:
    record: RawRecord
    event: Event


Outcome = Accepted | Rejected | Duplicate


class DeadLetter(BaseModel):
    """What is written to the dead-letter topic for a rejected record."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    reason: RejectReason
    detail: str
    source_topic: str
    partition: int
    offset: int
    key: str | None
    value: str | None
    failed_at: datetime

    @classmethod
    def from_rejected(cls, rejected: Rejected, failed_at: datetime) -> DeadLetter:
        record = rejected.record
        return cls(
            reason=rejected.reason,
            detail=rejected.detail,
            source_topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            key=record.key,
            value=None if record.value is None else record.value.decode(errors="replace"),
            failed_at=failed_at,
        )


class IngestionPipeline:
    def __init__(
        self,
        reference: ReferenceData,
        allowed_lateness_seconds: float = 10.0,
        dedup_capacity: int = 1_000_000,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if allowed_lateness_seconds < 0:
            raise ValueError("allowed_lateness_seconds must not be negative")
        if dedup_capacity < 1:
            raise ValueError("dedup_capacity must be at least 1")
        self._accounts = {a.account_id for a in reference.accounts}
        self._instruments = {i.instrument_id: i for i in reference.instruments}
        self._trader_account = {t.trader_id: t.account_id for t in reference.traders}
        self._lateness = timedelta(seconds=allowed_lateness_seconds)
        self._capacity = dedup_capacity
        self._clock = clock
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._latest: dict[tuple[str, int], datetime] = {}

    def process(self, record: RawRecord) -> Outcome:
        """Classify a record. Call `mark_processed` once an accepted event has been stored."""
        if record.value is None:
            return Rejected(record, RejectReason.MALFORMED, "record has no value")
        try:
            event = parse_event(record.value)
        except ValidationError as error:
            return _schema_rejection(record, error)

        if topic_for(event) != record.topic:
            detail = f"{event.event_type} does not belong on {record.topic}"
            return Rejected(record, RejectReason.TOPIC_MISMATCH, detail)
        problem = self._check_references(event)
        if problem:
            return Rejected(record, *problem)

        if str(event.event_id) in self._seen:
            return Duplicate(record, event)

        latest = self._latest.get((record.topic, record.partition))
        is_late = latest is not None and event.event_ts < latest - self._lateness
        return Accepted(record, event, is_late, self._clock())

    def mark_processed(self, accepted: Accepted) -> None:
        """Remember the event id and advance the partition's event-time watermark."""
        self._seen[str(accepted.event.event_id)] = None
        while len(self._seen) > self._capacity:
            self._seen.popitem(last=False)
        key = (accepted.record.topic, accepted.record.partition)
        current = self._latest.get(key)
        if current is None or accepted.event.event_ts > current:
            self._latest[key] = accepted.event.event_ts

    def _check_references(self, event: Event) -> tuple[RejectReason, str] | None:
        has_account = isinstance(event, (*_ORDER_EVENTS, AccountActivity))
        if has_account and event.account_id not in self._accounts:
            return RejectReason.UNKNOWN_ACCOUNT, event.account_id
        if isinstance(event, AccountActivity):
            return None

        instrument = self._instruments.get(event.instrument_id)
        if instrument is None:
            return RejectReason.UNKNOWN_INSTRUMENT, event.instrument_id
        is_priced = isinstance(event, (*_ORDER_EVENTS, MarketPrice))
        if is_priced and (event.currency, event.exchange) != (
            instrument.currency,
            instrument.exchange,
        ):
            detail = f"{event.instrument_id} is {instrument.currency} on {instrument.exchange}"
            return RejectReason.INSTRUMENT_MISMATCH, detail
        is_order = isinstance(event, _ORDER_EVENTS)
        if is_order and self._trader_account.get(event.trader_id) != event.account_id:
            detail = f"{event.trader_id} does not trade for {event.account_id}"
            return RejectReason.TRADER_MISMATCH, detail
        return None


def _schema_rejection(record: RawRecord, error: ValidationError) -> Rejected:
    errors = error.errors(include_url=False, include_input=False)
    if any(e["type"] == "json_invalid" for e in errors):
        return Rejected(record, RejectReason.MALFORMED, "value is not valid JSON")
    detail = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in errors[:5])
    return Rejected(record, RejectReason.SCHEMA_INVALID, detail)
