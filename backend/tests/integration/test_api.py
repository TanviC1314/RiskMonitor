"""The API over a real database filled by the real pipeline and sink."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from sentineltrade.api.app import create_app
from sentineltrade.common.events import serialize_event, topic_for
from sentineltrade.db.reference import load_reference
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.ingestion.pipeline import Accepted, IngestionPipeline, RawRecord, Rejected
from sentineltrade.ingestion.postgres import PostgresSink

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def data():
    return generate_events(FlowConfig(seed=71, duration_seconds=30))


@pytest.fixture
def api(engine, data):
    load_reference(engine, data.reference)
    sink = PostgresSink(engine, consumer_group="test")
    pipeline = IngestionPipeline(data.reference)
    records = [
        RawRecord(topic_for(e), 0, n, None, serialize_event(e)) for n, e in enumerate(data.events)
    ]
    records += [RawRecord("trading-orders", 1, n, "k", b"junk") for n in range(3)]
    for record in records:
        outcome = pipeline.process(record)
        if isinstance(outcome, Rejected):
            sink.reject(outcome, datetime.now(UTC))
        else:
            assert isinstance(outcome, Accepted)
            sink.accept(outcome)
            pipeline.mark_processed(outcome)
    sink.flush()
    with TestClient(create_app(engine)) as client:
        yield client


def orders_and_trades(data):
    return [e for e in data.events if hasattr(e, "order_id")]


def all_pages(api, path, **params):
    items, cursor = [], None
    while True:
        response = api.get(path, params=params | ({"cursor": cursor} if cursor else {}))
        assert response.status_code == 200, response.text
        items += response.json()["items"]
        cursor = response.json()["next_cursor"]
        if cursor is None:
            return items


def test_paging_returns_every_event_once_newest_first(api, data):
    items = all_pages(api, "/api/v1/events", limit=7)
    expected = orders_and_trades(data)
    assert sorted(i["event_id"] for i in items) == sorted(str(e.event_id) for e in expected)
    keys = [(datetime.fromisoformat(i["event_ts"]), i["event_id"]) for i in items]
    assert keys == sorted(keys, reverse=True)


def test_filters_combine(api, data):
    sample = orders_and_trades(data)[5]
    items = all_pages(
        api,
        "/api/v1/events",
        instrument_id=sample.instrument_id,
        account_id=sample.account_id,
        event_type=sample.event_type.value,
    )
    expected = {
        str(e.event_id)
        for e in orders_and_trades(data)
        if (e.instrument_id, e.account_id, e.event_type)
        == (sample.instrument_id, sample.account_id, sample.event_type)
    }
    assert {i["event_id"] for i in items} == expected


def test_time_window_includes_since_and_excludes_until(api, data):
    events = orders_and_trades(data)
    since, until = events[10].event_ts, events[40].event_ts
    items = all_pages(api, "/api/v1/events", since=since.isoformat(), until=until.isoformat())
    assert {i["event_id"] for i in items} == {
        str(e.event_id) for e in events if since <= e.event_ts < until
    }


def test_any_event_can_be_fetched_with_its_lineage(api, data):
    for kind in ("ORDER_NEW", "MARKET_PRICE", "ACCOUNT_ACTIVITY"):
        event = next(e for e in data.events if e.event_type == kind)
        body = api.get(f"/api/v1/events/{event.event_id}").json()
        assert body["event"]["event_type"] == kind
        assert body["lineage"]["kafka_offset"] == data.events.index(event)
        assert body["lineage"]["source"] == event.source
    assert api.get(f"/api/v1/events/{uuid4()}").status_code == 404


def test_reference_data(api, data):
    accounts = all_pages(api, "/api/v1/accounts", limit=9)
    assert [a["account_id"] for a in accounts] == sorted(
        a.account_id for a in data.reference.accounts
    )
    account_id = accounts[0]["account_id"]
    detail = api.get(f"/api/v1/accounts/{account_id}").json()
    assert {t["trader_id"] for t in detail["traders"]} == {
        t.trader_id for t in data.reference.traders_of(account_id)
    }
    instruments = all_pages(api, "/api/v1/instruments", limit=3)
    assert len(instruments) == len(data.reference.instruments)
    assert api.get("/api/v1/instruments/INS-999").status_code == 404
    assert api.get("/api/v1/accounts/nobody").status_code == 404


def test_data_quality(api, data):
    summary = api.get("/api/v1/data-quality/summary").json()
    assert summary["accepted"] == len(data.events)
    assert summary["rejected"] == 3
    assert summary["rejected_by_reason"] == {"MALFORMED": 3}
    letters = all_pages(api, "/api/v1/data-quality/dead-letters", limit=2)
    assert [item["kafka_offset"] for item in letters] == [2, 1, 0]
    assert api.get("/api/v1/data-quality/dead-letters?reason=UNKNOWN_ACCOUNT").json()["items"] == []
    assert api.get("/health/ready").json() == {"status": "ready"}
