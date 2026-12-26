"""The alerts endpoints over alerts raised from generated scenarios."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from sentineltrade.api.app import create_app
from sentineltrade.db.reference import load_reference
from sentineltrade.detection.alerts import build_alert
from sentineltrade.detection.spoofing import SpoofingDetector
from sentineltrade.detection.store import PostgresAlertStore
from sentineltrade.generator.flow import FlowConfig, generate_events

pytestmark = pytest.mark.integration

RAISED = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=101, duration_seconds=600, spoofing_scenarios=4))


@pytest.fixture(scope="module")
def alerts(data):
    detector = SpoofingDetector()
    for event in data.events:
        detector.add(event)
    found = detector.evaluate()
    # two alerts share each time, so paging has to break ties
    return [build_alert(d, RAISED + timedelta(seconds=n // 2)) for n, d in enumerate(found)]


@pytest.fixture
def api(engine, data, alerts):
    load_reference(engine, data.reference)
    store = PostgresAlertStore(engine)
    for item in alerts:
        store.save(item)
    with TestClient(create_app(engine)) as client:
        yield client


def all_pages(api, **params):
    items, cursor = [], None
    while True:
        response = api.get("/api/v1/alerts", params=params | ({"cursor": cursor} if cursor else {}))
        assert response.status_code == 200, response.text
        items += response.json()["items"]
        cursor = response.json()["next_cursor"]
        if cursor is None:
            return items


def test_paging_returns_every_alert_once_newest_first(api, alerts):
    assert len(alerts) >= 4
    items = all_pages(api, limit=3)
    assert sorted(i["alert_id"] for i in items) == sorted(str(a.alert_id) for a in alerts)
    keys = [(datetime.fromisoformat(i["detected_at"]), i["alert_id"]) for i in items]
    assert keys == sorted(keys, reverse=True)


def test_filters(api, alerts):
    sample = alerts[0]
    by_account = all_pages(api, account_id=sample.account_id)
    assert {i["alert_id"] for i in by_account} == {
        str(a.alert_id) for a in alerts if a.account_id == sample.account_id
    }
    by_severity = all_pages(api, severity=sample.severity.value, min_score=sample.risk_score)
    assert {i["alert_id"] for i in by_severity} == {
        str(a.alert_id)
        for a in alerts
        if a.severity is sample.severity and a.risk_score >= sample.risk_score
    }


def test_an_alert_is_returned_with_everything_needed_to_review_it(api, alerts):
    expected = alerts[0]
    body = api.get(f"/api/v1/alerts/{expected.alert_id}").json()
    assert body["explanation"] == expected.explanation
    assert body["risk_score"] == expected.risk_score
    assert body["triggered_rules"][0]["rule_id"] == "SPOOFING"
    assert sum(c["points"] for c in body["score_breakdown"]) == pytest.approx(body["risk_score"])
    assert {e["event_id"] for e in body["evidence"]} == {str(e.event_id) for e in expected.evidence}
    assert body["transaction_ids"] == list(expected.transaction_ids)
    assert api.get(f"/api/v1/alerts/{uuid4()}").status_code == 404
