"""What ingestion accepted, and what it rejected and why."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel
from sqlalchemy import func, select

from sentineltrade.api.deps import Database
from sentineltrade.api.pagination import Cursor, Limit, Page, decode_cursor, encode_cursor
from sentineltrade.db.schema import dead_letter_event, ingestion_run
from sentineltrade.ingestion.pipeline import RejectReason

router = APIRouter(prefix="/api/v1/data-quality", tags=["data quality"])


class IngestionRun(BaseModel):
    run_id: UUID
    started_at: datetime
    last_flush_at: datetime
    consumer_group: str
    code_version: str
    accepted: int
    duplicates: int
    rejected: int
    late: int


class Summary(BaseModel):
    accepted: int
    duplicates: int
    rejected: int
    late: int
    rejected_by_reason: dict[str, int]
    recent_runs: list[IngestionRun]


class DeadLetterRecord(BaseModel):
    id: int
    reason: str
    detail: str
    source_topic: str
    kafka_partition: int
    kafka_offset: int
    record_key: str | None
    record_value: str | None
    failed_at: datetime


@router.get("/summary")
def summary(database: Database) -> Summary:
    run = ingestion_run.c
    totals = database.execute(
        select(
            *(
                func.coalesce(func.sum(run[name]), 0).label(name)
                for name in ("accepted", "duplicates", "rejected", "late")
            )
        )
    ).mappings()
    reasons = database.execute(
        select(dead_letter_event.c.reason, func.count()).group_by(dead_letter_event.c.reason)
    ).all()
    recent = database.execute(
        select(ingestion_run).order_by(run.started_at.desc()).limit(10)
    ).mappings()
    return Summary(
        **totals.one(),
        rejected_by_reason=dict(reasons),
        recent_runs=[IngestionRun.model_validate(dict(row)) for row in recent],
    )


@router.get("/dead-letters", summary="Rejected records, newest first")
def dead_letters(
    database: Database,
    reason: RejectReason | None = None,
    limit: Limit = 100,
    cursor: Cursor = None,
) -> Page[DeadLetterRecord]:
    letter = dead_letter_event.c
    query = select(*(letter[name] for name in DeadLetterRecord.model_fields))
    if reason is not None:
        query = query.where(letter.reason == reason)
    if cursor is not None:
        query = query.where(letter.id < decode_cursor(cursor, int)[0])
    rows = database.execute(query.order_by(letter.id.desc()).limit(limit + 1)).mappings().all()
    items = [DeadLetterRecord.model_validate(dict(row)) for row in rows[:limit]]
    next_cursor = encode_cursor(items[-1].id) if len(rows) > limit else None
    return Page(items=items, next_cursor=next_cursor)
