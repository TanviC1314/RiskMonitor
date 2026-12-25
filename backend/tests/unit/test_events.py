import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from sentineltrade.common.events import (
    TOPIC_BY_EVENT_TYPE,
    AccountActivity,
    EventType,
    MarketPrice,
    OrderCancel,
    OrderNew,
    Side,
    TradeExecution,
    parse_event,
    partition_key,
    serialize_event,
    topic_for,
)

ORDER = {
    "event_id": "6f1c2a9e-3b7d-4c51-9a2e-0d8f5b7c1e44",
    "event_type": "ORDER_NEW",
    "schema_version": 1,
    "event_ts": "2026-01-15T10:32:04.125Z",
    "source": "generator-run-0001",
    "account_id": "ACC-000123",
    "trader_id": "TRD-0042",
    "instrument_id": "INS-007",
    "order_id": "ORD-00009182",
    "side": "BUY",
    "price": "101.25",
    "quantity": 5000,
    "currency": "EUR",
    "exchange": "XSIM",
    "order_type": "LIMIT",
}


def order(**changes):
    return {**ORDER, **changes}


def test_documented_example_parses():
    event = parse_event(order())
    assert isinstance(event, OrderNew)
    assert event.side is Side.BUY
    assert event.price == Decimal("101.25")
    assert event.event_ts == datetime(2026, 1, 15, 10, 32, 4, 125000, tzinfo=UTC)


def test_json_round_trip_keeps_decimals_exact():
    event = parse_event(order(price="0.1"))
    wire = json.loads(serialize_event(event))
    assert wire["price"] == "0.1"  # a string, never a binary float
    assert wire["event_ts"].endswith("Z")
    assert parse_event(serialize_event(event)) == event


def test_parses_from_json_bytes():
    assert isinstance(parse_event(json.dumps(ORDER).encode()), OrderNew)


def test_timestamp_with_offset_is_normalised_to_utc():
    event = parse_event(order(event_ts="2026-01-15T11:32:04+01:00"))
    assert event.event_ts == datetime(2026, 1, 15, 10, 32, 4, tzinfo=UTC)
    assert event.event_ts.utcoffset().total_seconds() == 0


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("event_ts", "2026-01-15T10:32:04"),  # no timezone
        ("quantity", 0),
        ("quantity", -10),
        ("quantity", 5000.5),
        ("price", "0"),
        ("price", "-1.5"),
        ("price", "abc"),
        ("side", "HOLD"),
        ("order_type", "STOP"),
        ("currency", "eur"),
        ("currency", "EURO"),
        ("account_id", ""),
        ("account_id", "ACC 1; DROP TABLE"),
        ("event_id", "not-a-uuid"),
        ("schema_version", 2),
    ],
)
def test_invalid_values_are_rejected(field, value):
    with pytest.raises(ValidationError):
        parse_event(order(**{field: value}))


REQUIRED_ORDER_FIELDS = [
    "event_id",
    "schema_version",
    "event_ts",
    "source",
    "account_id",
    "trader_id",
    "instrument_id",
    "order_id",
    "side",
    "price",
    "quantity",
    "currency",
    "exchange",
    "order_type",
]


@pytest.mark.parametrize("field", REQUIRED_ORDER_FIELDS)
def test_missing_required_field_is_rejected(field):
    record = order()
    del record[field]
    with pytest.raises(ValidationError) as error:
        parse_event(record)
    assert field in str(error.value)


def test_unknown_field_is_rejected():
    with pytest.raises(ValidationError):
        parse_event(order(surprise="x"))


def test_unknown_event_type_is_rejected():
    with pytest.raises(ValidationError):
        parse_event(order(event_type="ORDER_TELEPORT"))


def test_events_are_immutable():
    event = parse_event(order())
    with pytest.raises(ValidationError):
        event.quantity = 1


def test_trade_execution_requires_match_and_trade_ids():
    record = order(event_type="TRADE_EXECUTION", trade_id="TRD-1", match_id="MCH-1")
    assert isinstance(parse_event(record), TradeExecution)
    del record["match_id"]
    with pytest.raises(ValidationError):
        parse_event(record)


def test_market_price_rejects_crossed_quote():
    base = {
        "event_id": "6f1c2a9e-3b7d-4c51-9a2e-0d8f5b7c1e45",
        "event_type": "MARKET_PRICE",
        "schema_version": 1,
        "event_ts": "2026-01-15T10:32:04Z",
        "source": "generator-run-0001",
        "instrument_id": "INS-007",
        "bid": "101.20",
        "ask": "101.30",
        "last_price": "101.25",
        "currency": "EUR",
        "exchange": "XSIM",
    }
    assert isinstance(parse_event(base), MarketPrice)
    with pytest.raises(ValidationError):
        parse_event({**base, "bid": "101.40"})


def test_every_event_type_has_a_topic_from_the_design():
    assert set(TOPIC_BY_EVENT_TYPE) == set(EventType)
    design_topics = {
        "trading-orders",
        "trade-executions",
        "order-cancellations",
        "market-events",
        "account-events",
    }
    assert set(TOPIC_BY_EVENT_TYPE.values()) == design_topics


def test_topic_and_key_routing():
    cancel = parse_event(order(event_type="ORDER_CANCEL"))
    assert isinstance(cancel, OrderCancel)
    assert topic_for(cancel) == "order-cancellations"
    assert partition_key(cancel) == "INS-007"

    activity = parse_event(
        {
            "event_id": "6f1c2a9e-3b7d-4c51-9a2e-0d8f5b7c1e46",
            "event_type": "ACCOUNT_ACTIVITY",
            "schema_version": 1,
            "event_ts": "2026-01-15T10:32:04Z",
            "source": "generator-run-0001",
            "account_id": "ACC-000123",
            "activity_type": "LOGIN",
        }
    )
    assert isinstance(activity, AccountActivity)
    assert topic_for(activity) == "account-events"
    assert partition_key(activity) == "ACC-000123"


@pytest.mark.parametrize("stamp", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"])
def test_timestamp_that_cannot_be_converted_to_utc_is_a_validation_error(stamp):
    # must not escape as OverflowError: the consumer only handles validation errors
    with pytest.raises(ValidationError):
        parse_event(order(event_ts=stamp))


@pytest.mark.parametrize("headline", ["bad\u0000byte", "line\nbreak", "bell\u0007", ""])
def test_headline_with_control_characters_is_rejected(headline):
    record = {
        "event_id": "6f1c2a9e-3b7d-4c51-9a2e-0d8f5b7c1e47",
        "event_type": "ANNOUNCEMENT",
        "schema_version": 1,
        "event_ts": "2026-01-15T10:32:04Z",
        "source": "generator-run-0001",
        "instrument_id": "INS-007",
        "announcement_type": "EARNINGS",
        "headline": headline,
        "materiality": "HIGH",
    }
    with pytest.raises(ValidationError):
        parse_event(record)
    assert parse_event({**record, "headline": "Résultats: up 4% (simulated)"})
