"""Event schemas shared by every SentinelTrade component.

These models are the contract described in docs/DATA_DICTIONARY.md. Money-like values are
`Decimal` in code and strings on the wire, so no floating-point rounding is involved.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    TypeAdapter,
    field_validator,
    model_validator,
)

SCHEMA_VERSION = 1

Identifier = Annotated[
    str, StringConstraints(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_\-]+$")
]
CurrencyCode = Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
ExchangeCode = Annotated[str, StringConstraints(pattern=r"^[A-Z0-9]{2,10}$")]
Price = Annotated[Decimal, Field(gt=0, max_digits=18, decimal_places=6)]
Quantity = Annotated[int, Field(gt=0, le=1_000_000_000)]


class EventType(StrEnum):
    ORDER_NEW = "ORDER_NEW"
    ORDER_MODIFY = "ORDER_MODIFY"
    ORDER_CANCEL = "ORDER_CANCEL"
    TRADE_EXECUTION = "TRADE_EXECUTION"
    ACCOUNT_ACTIVITY = "ACCOUNT_ACTIVITY"
    MARKET_PRICE = "MARKET_PRICE"
    ANNOUNCEMENT = "ANNOUNCEMENT"


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"

    @property
    def opposite(self) -> Side:
        return Side.SELL if self is Side.BUY else Side.BUY


class OrderType(StrEnum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


class ActivityType(StrEnum):
    LOGIN = "LOGIN"
    LOGOUT = "LOGOUT"
    LIMIT_CHANGE = "LIMIT_CHANGE"
    DEPOSIT = "DEPOSIT"
    WITHDRAWAL = "WITHDRAWAL"


class AnnouncementType(StrEnum):
    EARNINGS = "EARNINGS"
    MERGER = "MERGER"
    GUIDANCE = "GUIDANCE"
    REGULATORY = "REGULATORY"


class Materiality(StrEnum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class _EventBase(BaseModel):
    """Fields present on every event."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: UUID
    schema_version: Literal[1]  # required: a record without it has an unknown contract
    event_ts: AwareDatetime
    source: Identifier

    @field_validator("event_ts")
    @classmethod
    def _to_utc(cls, value: datetime) -> datetime:
        try:
            return value.astimezone(UTC)
        except OverflowError as error:  # e.g. year 1 with a positive offset
            raise ValueError("timestamp cannot be represented in UTC") from error


class _OrderFields(_EventBase):
    """Fields shared by order and execution events."""

    account_id: Identifier
    trader_id: Identifier
    instrument_id: Identifier
    order_id: Identifier
    side: Side
    price: Price
    quantity: Quantity
    currency: CurrencyCode
    exchange: ExchangeCode
    order_type: OrderType


class OrderNew(_OrderFields):
    event_type: Literal[EventType.ORDER_NEW] = EventType.ORDER_NEW


class OrderModify(_OrderFields):
    """New price and remaining quantity of an existing order."""

    event_type: Literal[EventType.ORDER_MODIFY] = EventType.ORDER_MODIFY


class OrderCancel(_OrderFields):
    """Quantity is the amount cancelled; price is the order's price."""

    event_type: Literal[EventType.ORDER_CANCEL] = EventType.ORDER_CANCEL


class TradeExecution(_OrderFields):
    """One side of a match. Both sides share `match_id`; `trade_id` is unique per record."""

    event_type: Literal[EventType.TRADE_EXECUTION] = EventType.TRADE_EXECUTION
    trade_id: Identifier
    match_id: Identifier


class AccountActivity(_EventBase):
    event_type: Literal[EventType.ACCOUNT_ACTIVITY] = EventType.ACCOUNT_ACTIVITY
    account_id: Identifier
    activity_type: ActivityType


class MarketPrice(_EventBase):
    event_type: Literal[EventType.MARKET_PRICE] = EventType.MARKET_PRICE
    instrument_id: Identifier
    bid: Price
    ask: Price
    last_price: Price
    currency: CurrencyCode
    exchange: ExchangeCode

    @model_validator(mode="after")
    def _ask_not_below_bid(self) -> MarketPrice:
        if self.ask < self.bid:
            raise ValueError("ask must not be below bid")
        return self


class Announcement(_EventBase):
    event_type: Literal[EventType.ANNOUNCEMENT] = EventType.ANNOUNCEMENT
    instrument_id: Identifier
    announcement_type: AnnouncementType
    # Control characters are refused: PostgreSQL cannot store NUL, and none belong in a headline.
    headline: Annotated[
        str, StringConstraints(min_length=1, max_length=200, pattern=r"^[^\x00-\x1f\x7f]*$")
    ]
    materiality: Materiality


Event = Annotated[
    OrderNew
    | OrderModify
    | OrderCancel
    | TradeExecution
    | AccountActivity
    | MarketPrice
    | Announcement,
    Field(discriminator="event_type"),
]

_EVENT_ADAPTER: TypeAdapter[Event] = TypeAdapter(Event)

TOPIC_BY_EVENT_TYPE: dict[EventType, str] = {
    EventType.ORDER_NEW: "trading-orders",
    EventType.ORDER_MODIFY: "trading-orders",
    EventType.ORDER_CANCEL: "order-cancellations",
    EventType.TRADE_EXECUTION: "trade-executions",
    EventType.ACCOUNT_ACTIVITY: "account-events",
    EventType.MARKET_PRICE: "market-events",
    EventType.ANNOUNCEMENT: "market-events",
}


def parse_event(raw: str | bytes | dict) -> Event:
    """Validate a raw record and return the typed event.

    Raises `pydantic.ValidationError` when the record does not satisfy the schema.
    """
    if isinstance(raw, dict):
        return _EVENT_ADAPTER.validate_python(raw)
    return _EVENT_ADAPTER.validate_json(raw)


def serialize_event(event: Event) -> bytes:
    """JSON bytes for the wire: decimals as strings, timestamps as ISO-8601 UTC."""
    return _EVENT_ADAPTER.dump_json(event)


def topic_for(event: Event) -> str:
    return TOPIC_BY_EVENT_TYPE[event.event_type]


def partition_key(event: Event) -> str:
    """Kafka key: account for account events, otherwise the instrument."""
    if isinstance(event, AccountActivity):
        return event.account_id
    return event.instrument_id
