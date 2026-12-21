"""Turns a clean event list into a realistic, imperfect delivery stream.

Real feeds contain duplicates, damaged records and late arrivals. Faults are applied to the
serialised records (a damaged record cannot be a valid model) and every injected fault is
listed in a manifest, so data-quality checks can be measured against known ground truth.

Not modelled here: bursts. A burst is a property of replay speed, so it belongs to the
producer, which can compress arrival times of a window.
"""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from sentineltrade.common.events import Event, partition_key, serialize_event, topic_for


class FaultType(StrEnum):
    DUPLICATE = "DUPLICATE"
    MISSING_FIELD = "MISSING_FIELD"
    INVALID_VALUE = "INVALID_VALUE"
    UNKNOWN_REFERENCE = "UNKNOWN_REFERENCE"
    LATE = "LATE"


class FaultConfig(BaseModel):
    """Per-event probabilities. The first three corruptions are mutually exclusive."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    seed: int = 42
    missing_field_rate: float = Field(default=0.0, ge=0, le=1)
    invalid_value_rate: float = Field(default=0.0, ge=0, le=1)
    unknown_reference_rate: float = Field(default=0.0, ge=0, le=1)
    duplicate_rate: float = Field(default=0.0, ge=0, le=1)
    late_rate: float = Field(default=0.0, ge=0, le=1)
    late_min_seconds: float = Field(default=30.0, gt=0)
    late_max_seconds: float = Field(default=300.0, gt=0)

    @model_validator(mode="after")
    def _check(self) -> FaultConfig:
        if self.missing_field_rate + self.invalid_value_rate + self.unknown_reference_rate > 1:
            raise ValueError("corruption rates must sum to at most 1")
        if self.late_max_seconds < self.late_min_seconds:
            raise ValueError("late_max_seconds must not be below late_min_seconds")
        return self


class Delivery(BaseModel):
    """One record as it arrives at the pipeline."""

    model_config = ConfigDict(frozen=True)

    arrival_ts: datetime
    topic: str
    key: str
    value: dict[str, Any]


class FaultRecord(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: str
    fault: FaultType
    detail: str


class FaultedStream(BaseModel):
    model_config = ConfigDict(frozen=True)

    deliveries: list[Delivery]
    faults: list[FaultRecord]


# Fields that routing and deduplication depend on are never removed.
_PROTECTED_FIELDS = frozenset({"event_type", "event_id"})
_INVALID_VALUES: tuple[tuple[str, Any], ...] = (
    ("quantity", -100),
    ("quantity", 0),
    ("price", "-1.50"),
    ("price", "0"),
    ("side", "HOLD"),
    ("currency", "eur"),
    ("event_ts", "2026-13-45T25:61:00"),
    ("event_ts", "2026-01-15T10:00:00"),  # no timezone
)
_UNKNOWN_REFERENCES = {"instrument_id": "INS-999", "account_id": "ACC-999999"}


def apply_faults(events: list[Event], config: FaultConfig | None = None) -> FaultedStream:
    config = config or FaultConfig()
    rng = random.Random(f"{config.seed}:faults")
    deliveries: list[Delivery] = []
    faults: list[FaultRecord] = []

    for event in events:
        payload: dict[str, Any] = json.loads(serialize_event(event))
        event_id = payload["event_id"]
        arrival = event.event_ts

        roll = rng.random()
        if roll < config.missing_field_rate:
            field = rng.choice(sorted(set(payload) - _PROTECTED_FIELDS))
            del payload[field]
            faults.append(
                FaultRecord(event_id=event_id, fault=FaultType.MISSING_FIELD, detail=field)
            )
        elif roll < config.missing_field_rate + config.invalid_value_rate:
            options = [(f, v) for f, v in _INVALID_VALUES if f in payload]
            field, value = rng.choice(options)
            payload[field] = value
            faults.append(
                FaultRecord(
                    event_id=event_id, fault=FaultType.INVALID_VALUE, detail=f"{field}={value}"
                )
            )
        elif roll < (
            config.missing_field_rate + config.invalid_value_rate + config.unknown_reference_rate
        ):
            options = [f for f in _UNKNOWN_REFERENCES if f in payload]
            field = rng.choice(options)
            payload[field] = _UNKNOWN_REFERENCES[field]
            faults.append(
                FaultRecord(event_id=event_id, fault=FaultType.UNKNOWN_REFERENCE, detail=field)
            )

        if rng.random() < config.late_rate:
            delay = rng.uniform(config.late_min_seconds, config.late_max_seconds)
            arrival = event.event_ts + timedelta(seconds=delay)
            faults.append(
                FaultRecord(event_id=event_id, fault=FaultType.LATE, detail=f"{delay:.1f}s")
            )

        topic, key = topic_for(event), partition_key(event)
        deliveries.append(Delivery(arrival_ts=arrival, topic=topic, key=key, value=payload))

        if rng.random() < config.duplicate_rate:
            repeat = arrival + timedelta(seconds=rng.uniform(0.05, 5.0))
            deliveries.append(Delivery(arrival_ts=repeat, topic=topic, key=key, value=payload))
            faults.append(
                FaultRecord(event_id=event_id, fault=FaultType.DUPLICATE, detail="repeat")
            )

    deliveries.sort(key=lambda d: d.arrival_ts)  # stable
    return FaultedStream(deliveries=deliveries, faults=faults)
