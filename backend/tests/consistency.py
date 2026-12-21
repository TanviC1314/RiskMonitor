"""Replays a generated event list and asserts it is internally consistent.

Used by the generator tests: a stream passes only if every order, modification, cancellation and
execution is explainable from the events before it.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal

from sentineltrade.common.events import (
    Event,
    EventType,
    OrderCancel,
    OrderModify,
    OrderNew,
    OrderType,
    TradeExecution,
)
from sentineltrade.generator.reference import ReferenceData


@dataclass
class _Order:
    account_id: str
    instrument_id: str
    side: object
    price: Decimal
    remaining: int
    order_type: OrderType


def check_consistency(events: list[Event], reference: ReferenceData) -> None:
    instruments = {i.instrument_id: i for i in reference.instruments}
    group_of = {a.account_id: a.group_id for a in reference.accounts}
    orders: dict[str, _Order] = {}
    matches: dict[str, list[TradeExecution]] = defaultdict(list)
    seen_ids = set()
    previous_ts = None

    for event in events:
        assert event.event_id not in seen_ids, f"duplicate event_id {event.event_id}"
        seen_ids.add(event.event_id)
        if previous_ts is not None:
            assert event.event_ts >= previous_ts, "events are not in event-time order"
        previous_ts = event.event_ts

        if isinstance(event, (OrderNew, OrderModify, OrderCancel, TradeExecution)):
            instrument = instruments[event.instrument_id]
            assert event.currency == instrument.currency
            assert event.exchange == instrument.exchange

        if isinstance(event, OrderNew):
            assert event.order_id not in orders, f"order id reused: {event.order_id}"
            if event.order_type is OrderType.LIMIT:
                assert event.price % instruments[event.instrument_id].tick_size == 0
            orders[event.order_id] = _Order(
                event.account_id,
                event.instrument_id,
                event.side,
                event.price,
                event.quantity,
                event.order_type,
            )
        elif isinstance(event, (OrderModify, OrderCancel, TradeExecution)):
            order = orders.get(event.order_id)
            assert order is not None, f"{event.event_type} for unknown order {event.order_id}"
            assert order.remaining > 0, f"{event.event_type} on closed order {event.order_id}"
            assert (event.account_id, event.instrument_id, event.side) == (
                order.account_id,
                order.instrument_id,
                order.side,
            )
            if isinstance(event, OrderModify):
                assert event.price % instruments[event.instrument_id].tick_size == 0
                order.price, order.remaining = event.price, event.quantity
            elif isinstance(event, OrderCancel):
                assert event.quantity == order.remaining, "cancel must equal the open quantity"
                assert event.price == order.price
                order.remaining = 0
            else:
                assert event.quantity <= order.remaining, "overfill"
                order.remaining -= event.quantity
                matches[event.match_id].append(event)

    for match_id, sides in matches.items():
        assert len(sides) == 2, f"match {match_id} has {len(sides)} executions"
        first, second = sides
        assert first.side is not second.side
        assert (first.price, first.quantity) == (second.price, second.quantity)
        assert first.instrument_id == second.instrument_id
        assert first.account_id != second.account_id, "self trade"
        group = group_of[first.account_id]
        assert group is None or group != group_of[second.account_id], "related accounts matched"
        assert first.trade_id != second.trade_id


def count_by_type(events: list[Event]) -> dict[EventType, int]:
    counts: dict[EventType, int] = defaultdict(int)
    for event in events:
        counts[event.event_type] += 1
    return counts
