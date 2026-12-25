"""Stored events and their lineage."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import AwareDatetime, BaseModel
from sqlalchemy import select, tuple_

from sentineltrade.api.deps import Database, IdFilter
from sentineltrade.api.errors import not_found
from sentineltrade.api.pagination import Cursor, Limit, Page, decode_cursor, encode_cursor
from sentineltrade.common.events import EventType
from sentineltrade.db.schema import account_event, market_event, trading_event

router = APIRouter(prefix="/api/v1/events", tags=["events"])


class TradingEvent(BaseModel):
    event_id: UUID
    event_type: str
    event_ts: datetime
    account_id: str
    trader_id: str
    instrument_id: str
    order_id: str
    side: str
    price: Decimal
    quantity: int
    order_type: str
    trade_id: str | None
    match_id: str | None
    is_late: bool


class Lineage(BaseModel):
    source: str
    schema_version: int
    ingested_at: datetime
    ingestion_run_id: UUID
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    is_late: bool


class EventDetail(BaseModel):
    event: dict
    lineage: Lineage


@router.get("", summary="Order and execution events, newest first")
def list_events(
    database: Database,
    instrument_id: IdFilter = None,
    account_id: IdFilter = None,
    order_id: IdFilter = None,
    event_type: EventType | None = None,
    since: Annotated[AwareDatetime | None, Query(description="event_ts >= since")] = None,
    until: Annotated[AwareDatetime | None, Query(description="event_ts < until")] = None,
    limit: Limit = 100,
    cursor: Cursor = None,
) -> Page[TradingEvent]:
    columns = trading_event.c
    query = select(*(columns[name] for name in TradingEvent.model_fields))
    for column, value in (
        (columns.instrument_id, instrument_id),
        (columns.account_id, account_id),
        (columns.order_id, order_id),
        (columns.event_type, event_type),
    ):
        if value is not None:
            query = query.where(column == value)
    if since is not None:
        query = query.where(columns.event_ts >= since)
    if until is not None:
        query = query.where(columns.event_ts < until)
    if cursor is not None:
        position = tuple_(columns.event_ts, columns.event_id)
        query = query.where(position < tuple_(*decode_cursor(cursor, datetime, UUID)))
    query = query.order_by(columns.event_ts.desc(), columns.event_id.desc()).limit(limit + 1)

    rows = database.execute(query).mappings().all()
    items = [TradingEvent.model_validate(dict(row)) for row in rows[:limit]]
    next_cursor = None
    if len(rows) > limit:
        next_cursor = encode_cursor(items[-1].event_ts, items[-1].event_id)
    return Page(items=items, next_cursor=next_cursor)


@router.get("/{event_id}", summary="Any event by id, with where it came from")
def get_event(database: Database, event_id: UUID) -> EventDetail:
    for table in (trading_event, market_event, account_event):
        row = database.execute(select(table).where(table.c.event_id == event_id)).mappings().first()
        if row is not None:
            return EventDetail(event=row["payload"], lineage=Lineage.model_validate(dict(row)))
    raise not_found("event")
