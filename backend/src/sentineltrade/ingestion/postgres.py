"""Stores accepted events and dead letters in PostgreSQL.

A batch is written in one transaction, together with the run's counters. Inserts ignore rows
that already exist, so records redelivered after a crash are not stored twice. This is the
durable counterpart of the pipeline's in-memory deduplication.
"""

from __future__ import annotations

import hashlib
import uuid
from collections import defaultdict
from datetime import UTC, datetime
from importlib.metadata import version

from sqlalchemy import Engine, Table, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import InterfaceError, OperationalError

from sentineltrade.common.events import AccountActivity, Announcement, Event, MarketPrice
from sentineltrade.db.schema import (
    account_event,
    dead_letter_event,
    ingestion_run,
    market_event,
    trading_event,
)
from sentineltrade.ingestion.pipeline import Accepted, Duplicate, Rejected
from sentineltrade.ingestion.sinks import TransientError


def _table_for(event: Event) -> Table:
    if isinstance(event, AccountActivity):
        return account_event
    if isinstance(event, MarketPrice | Announcement):
        return market_event
    return trading_event


def _event_row(accepted: Accepted, run_id: uuid.UUID) -> dict:
    event, record = accepted.event, accepted.record
    values = event.model_dump()
    row = {column.name: values.get(column.name) for column in _table_for(event).columns}
    row.update(
        ingested_at=accepted.ingested_at,
        ingestion_run_id=run_id,
        kafka_topic=record.topic,
        kafka_partition=record.partition,
        kafka_offset=record.offset,
        is_late=accepted.is_late,
        payload=event.model_dump(mode="json"),
    )
    return row


def _storable(text: str | None) -> str | None:
    """PostgreSQL text cannot hold NUL, and a rejected record may contain anything."""
    return None if text is None else text.replace("\x00", "\ufffd")


def _dead_letter_row(rejected: Rejected, failed_at: datetime, run_id: uuid.UUID) -> dict:
    record = rejected.record
    value = None if record.value is None else record.value.decode(errors="replace")
    return {
        "reason": str(rejected.reason),
        "detail": _storable(rejected.detail),
        "source_topic": record.topic,
        "kafka_partition": record.partition,
        "kafka_offset": record.offset,
        "record_key": _storable(record.key),
        "record_value": _storable(value),
        "value_hash": hashlib.sha256(record.value or b"").hexdigest(),
        "failed_at": failed_at,
        "ingestion_run_id": run_id,
    }


class PostgresSink:
    def __init__(self, engine: Engine, consumer_group: str) -> None:
        self._engine = engine
        self.run_id = uuid.uuid4()
        self.stored = 0
        self.already_stored = 0
        self._accepted: list[Accepted] = []
        self._rejected: list[tuple[Rejected, datetime]] = []
        self._duplicates = 0
        now = datetime.now(UTC)
        with engine.begin() as connection:
            connection.execute(
                insert(ingestion_run).values(
                    run_id=self.run_id,
                    started_at=now,
                    last_flush_at=now,
                    consumer_group=consumer_group,
                    code_version=version("sentineltrade"),
                    accepted=0,
                    duplicates=0,
                    rejected=0,
                    late=0,
                )
            )

    def accept(self, accepted: Accepted) -> None:
        self._accepted.append(accepted)

    def reject(self, rejected: Rejected, failed_at: datetime) -> None:
        self._rejected.append((rejected, failed_at))

    def duplicate(self, duplicate: Duplicate) -> None:
        self._duplicates += 1

    def flush(self) -> None:
        if not (self._accepted or self._rejected or self._duplicates):
            return
        try:
            stored = self._write_batch()
        except (OperationalError, InterfaceError) as error:
            # Only the driver's first line: the full message includes the SQL statement.
            reason = str(error.orig).splitlines()[0] if error.orig else type(error).__name__
            raise TransientError(f"database unavailable: {reason}") from None
        self.stored += stored
        self.already_stored += len(self._accepted) - stored
        self._accepted.clear()
        self._rejected.clear()
        self._duplicates = 0

    def _write_batch(self) -> int:
        """Write the buffered batch in one transaction. Returns the number of new events."""
        events: dict[Table, list[dict]] = defaultdict(list)
        for accepted in self._accepted:
            events[_table_for(accepted.event)].append(_event_row(accepted, self.run_id))
        letters = [_dead_letter_row(r, at, self.run_id) for r, at in self._rejected]

        stored = late = rejected = 0
        with self._engine.begin() as connection:
            for table, rows in events.items():
                statement = insert(table).on_conflict_do_nothing(index_elements=["event_id"])
                new = connection.execute(statement.returning(table.c.is_late), rows).scalars().all()
                stored += len(new)
                late += sum(new)
            if letters:
                statement = insert(dead_letter_event).on_conflict_do_nothing(
                    constraint="uq_dead_letter_event_position"
                )
                statement = statement.returning(dead_letter_event.c.id)
                rejected = len(connection.execute(statement, letters).all())
            run = ingestion_run.c
            connection.execute(
                update(ingestion_run)
                .where(run.run_id == self.run_id)
                .values(
                    last_flush_at=datetime.now(UTC),
                    accepted=run.accepted + stored,
                    duplicates=run.duplicates + self._duplicates + len(self._accepted) - stored,
                    rejected=run.rejected + rejected,
                    late=run.late + late,
                )
            )
        return stored
