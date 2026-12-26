"""Surveillance alerts and the evidence behind them.

An alert is a reason to review activity. It is not a finding, and its score is not a probability.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import AwareDatetime, BaseModel
from sqlalchemy import select, tuple_

from sentineltrade.api.deps import Database, IdFilter
from sentineltrade.api.errors import not_found
from sentineltrade.api.pagination import Cursor, Limit, Page, decode_cursor, encode_cursor
from sentineltrade.db.schema import alert, alert_evidence
from sentineltrade.detection.alerts import Evidence, RuleHit, ScoreComponent, Severity

router = APIRouter(prefix="/api/v1/alerts", tags=["alerts"])


class AlertSummary(BaseModel):
    alert_id: UUID
    category: str
    account_id: str
    instrument_id: str
    detected_at: datetime
    event_from: datetime
    event_to: datetime
    risk_score: float
    severity: Severity


class AlertDetail(AlertSummary):
    explanation: str
    score_breakdown: list[ScoreComponent]
    triggered_rules: list[RuleHit]
    transaction_ids: list[str]
    code_version: str
    evidence: list[Evidence]


@router.get("", summary="Alerts, most recently raised first")
def list_alerts(
    database: Database,
    severity: Severity | None = None,
    account_id: IdFilter = None,
    instrument_id: IdFilter = None,
    min_score: Annotated[float | None, Query(ge=0, le=100)] = None,
    since: Annotated[AwareDatetime | None, Query(description="event_to >= since")] = None,
    until: Annotated[AwareDatetime | None, Query(description="event_to < until")] = None,
    limit: Limit = 100,
    cursor: Cursor = None,
) -> Page[AlertSummary]:
    columns = alert.c
    query = select(*(columns[name] for name in AlertSummary.model_fields))
    for column, value in (
        (columns.severity, severity),
        (columns.account_id, account_id),
        (columns.instrument_id, instrument_id),
    ):
        if value is not None:
            query = query.where(column == value)
    if min_score is not None:
        query = query.where(columns.risk_score >= min_score)
    if since is not None:
        query = query.where(columns.event_to >= since)
    if until is not None:
        query = query.where(columns.event_to < until)
    if cursor is not None:
        position = tuple_(columns.detected_at, columns.alert_id)
        query = query.where(position < tuple_(*decode_cursor(cursor, datetime, UUID)))
    query = query.order_by(columns.detected_at.desc(), columns.alert_id.desc()).limit(limit + 1)

    rows = database.execute(query).mappings().all()
    items = [AlertSummary.model_validate(dict(row)) for row in rows[:limit]]
    next_cursor = None
    if len(rows) > limit:
        next_cursor = encode_cursor(items[-1].detected_at, items[-1].alert_id)
    return Page(items=items, next_cursor=next_cursor)


@router.get("/{alert_id}", summary="One alert with its score breakdown and evidence")
def get_alert(database: Database, alert_id: UUID) -> AlertDetail:
    row = database.execute(select(alert).where(alert.c.alert_id == alert_id)).mappings().first()
    if row is None:
        raise not_found("alert")
    evidence = database.execute(
        select(*(alert_evidence.c[name] for name in Evidence.model_fields))
        .where(alert_evidence.c.alert_id == alert_id)
        .order_by(alert_evidence.c.event_ts, alert_evidence.c.event_id)
    ).mappings()
    return AlertDetail.model_validate(dict(row) | {"evidence": [dict(e) for e in evidence]})
