from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import select

from sentineltrade.db.reference import load_reference
from sentineltrade.db.schema import alert as alert_table
from sentineltrade.db.schema import alert_evidence
from sentineltrade.detection.alerts import build_alert
from sentineltrade.detection.spoofing import SpoofingDetector
from sentineltrade.detection.store import PostgresAlertStore
from sentineltrade.generator.flow import FlowConfig, generate_events

pytestmark = pytest.mark.integration


def test_an_alert_is_stored_once_with_all_its_evidence(engine):
    data = generate_events(FlowConfig(seed=101, duration_seconds=240, spoofing_scenarios=3))
    load_reference(engine, data.reference)
    detector = SpoofingDetector()
    for event in data.events:
        detector.add(event)
    built = build_alert(detector.evaluate()[0], datetime.now(UTC))
    store = PostgresAlertStore(engine)

    assert store.save(built) is True
    assert store.save(built.model_copy(update={"detected_at": datetime.now(UTC)})) is False

    with engine.connect() as connection:
        (row,) = connection.execute(select(alert_table)).mappings().all()
        evidence = connection.execute(select(alert_evidence)).mappings().all()
    assert row["alert_id"] == built.alert_id
    assert row["detected_at"] == built.detected_at  # the first save wins
    assert row["risk_score"] == Decimal(str(built.risk_score))
    assert row["transaction_ids"] == list(built.transaction_ids)
    assert {e["event_id"] for e in evidence} == {e.event_id for e in built.evidence}
