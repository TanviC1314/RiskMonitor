"""Turns a detection into a scored, explainable alert.

The risk score orders the review queue. It is not a probability that anyone did anything wrong.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import BaseModel, ConfigDict, Field, model_validator

from sentineltrade.common.events import TradeExecution
from sentineltrade.detection.spoofing import RULE_ID, RULE_VERSION, SpoofingDetection


class Severity(StrEnum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class ScoringConfig(_Model):
    """Maximum points per component (summing to 100) and where the severity bands start."""

    size: float = Field(default=30, ge=0)
    speed: float = Field(default=20, ge=0)
    opposite_activity: float = Field(default=20, ge=0)
    unfilled: float = Field(default=10, ge=0)
    repetition: float = Field(default=20, ge=0)
    medium_from: float = Field(default=50, gt=0, le=100)
    high_from: float = Field(default=70, gt=0, le=100)

    @model_validator(mode="after")
    def _consistent(self) -> ScoringConfig:
        total = self.size + self.speed + self.opposite_activity + self.unfilled + self.repetition
        if abs(total - 100) > 1e-9:
            raise ValueError("component maximums must add up to 100")
        if self.medium_from >= self.high_from:
            raise ValueError("medium_from must be below high_from")
        return self


class ScoreComponent(_Model):
    name: str
    points: float
    maximum: float
    explanation: str


class RuleHit(_Model):
    rule_id: str
    version: int
    parameters: dict[str, float]


class Evidence(_Model):
    event_id: UUID
    role: str  # ORDER (the large order's life) or OPPOSITE_EXECUTION
    event_ts: datetime
    event: dict


class Alert(_Model):
    alert_id: UUID
    dedup_key: str
    category: str
    account_id: str
    instrument_id: str
    detected_at: datetime  # when the system raised it
    event_from: datetime  # event time of the first and last evidence
    event_to: datetime
    risk_score: float
    severity: Severity
    score_breakdown: tuple[ScoreComponent, ...]
    triggered_rules: tuple[RuleHit, ...]
    transaction_ids: tuple[str, ...]
    explanation: str
    evidence: tuple[Evidence, ...]


def score(detection: SpoofingDetection, config: ScoringConfig) -> tuple[ScoreComponent, ...]:
    p = detection.parameters
    fill_allowance = p.max_filled_fraction
    unfilled = 1 - detection.filled_fraction / fill_allowance if fill_allowance else 1.0
    measures = (
        (
            "size",
            config.size,
            detection.size_ratio / (2 * p.size_multiple),
            f"{detection.size_ratio:.1f} times the median recent order size",
        ),
        (
            "speed",
            config.speed,
            1 - detection.cancel_seconds / p.cancel_within_seconds,
            f"cancelled after {detection.cancel_seconds:.1f} s",
        ),
        (
            "opposite_activity",
            config.opposite_activity,
            detection.opposite_quantity / detection.median_quantity,
            f"{detection.opposite_quantity} executed on the opposite side",
        ),
        (
            "unfilled",
            config.unfilled,
            unfilled,
            f"{detection.filled_fraction:.0%} of the large order was filled",
        ),
        (
            "repetition",
            config.repetition,
            detection.prior_cycles / 2,
            f"{detection.prior_cycles} earlier occurrences by this account and instrument",
        ),
    )
    return tuple(
        ScoreComponent(
            name=name,
            points=round(maximum * min(1.0, max(0.0, value)), 1),
            maximum=maximum,
            explanation=explanation,
        )
        for name, maximum, value, explanation in measures
    )


def build_alert(
    detection: SpoofingDetection, detected_at: datetime, scoring: ScoringConfig | None = None
) -> Alert:
    scoring = scoring or ScoringConfig()
    breakdown = score(detection, scoring)
    total = round(sum(component.points for component in breakdown), 1)
    severity = Severity.LOW
    if total >= scoring.high_from:
        severity = Severity.HIGH
    elif total >= scoring.medium_from:
        severity = Severity.MEDIUM

    # The same order always gives the same key and id, so replaying events adds nothing.
    dedup_key = f"{RULE_ID}:{detection.account_id}:{detection.instrument_id}:{detection.order_id}"
    events = [("ORDER", e) for e in detection.order_events]
    events += [("OPPOSITE_EXECUTION", e) for e in detection.opposite_executions]
    evidence = tuple(
        Evidence(
            event_id=e.event_id, role=role, event_ts=e.event_ts, event=e.model_dump(mode="json")
        )
        for role, e in sorted(events, key=lambda item: (item[1].event_ts, str(item[1].event_id)))
    )
    trades = [e.trade_id for _, e in events if isinstance(e, TradeExecution)]
    explanation = (
        f"Account {detection.account_id} had a {detection.side} limit order in "
        f"{detection.instrument_id} for up to {detection.quantity}, {detection.size_ratio:.1f} "
        f"times the median recent order of {detection.median_quantity:g}. It was cancelled "
        f"{detection.cancel_seconds:.1f} s after it passed the size threshold, with "
        f"{detection.filled_fraction:.0%} filled. Between the order's entry and "
        f"{detection.parameters.opposite_window_seconds:g} s after its cancellation, the same "
        f"account executed {detection.opposite_quantity} on the {detection.side.opposite} side. "
        f"This pattern is an indicator for review. It does not establish intent or misconduct."
    )
    return Alert(
        alert_id=uuid5(NAMESPACE_URL, f"sentineltrade:alert:{dedup_key}"),
        dedup_key=dedup_key,
        category=RULE_ID,
        account_id=detection.account_id,
        instrument_id=detection.instrument_id,
        detected_at=detected_at,
        event_from=evidence[0].event_ts,
        event_to=evidence[-1].event_ts,
        risk_score=total,
        severity=severity,
        score_breakdown=breakdown,
        triggered_rules=(
            RuleHit(
                rule_id=RULE_ID,
                version=RULE_VERSION,
                parameters=detection.parameters.model_dump(),
            ),
        ),
        transaction_ids=tuple(sorted(trades)),
        explanation=explanation,
        evidence=evidence,
    )
