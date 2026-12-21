"""A small limit order book and matching engine that emits trading events.

Running the events through a real matching process keeps them mutually consistent: an
execution only exists when two resting or arriving orders actually cross, both sides of a match
share a `match_id`, and cancellations always refer to quantity that is still open.

Simplifications, deliberate for a synthetic generator: price-time priority on a single book per
instrument, one venue, no hidden or stop orders. Orders from the same account, or from accounts
in the same simulated group, never match each other: that mimics the self-trade prevention a
venue applies, and it means wash-trading scenarios have to be injected on purpose.
"""

from __future__ import annotations

import random
from bisect import insort
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from sentineltrade.common.events import (
    SCHEMA_VERSION,
    Event,
    MarketPrice,
    OrderCancel,
    OrderModify,
    OrderNew,
    OrderType,
    Side,
    TradeExecution,
)
from sentineltrade.generator.reference import ReferenceData

EXECUTION_DELAY = timedelta(milliseconds=1)


@dataclass(eq=False)
class RestingOrder:
    order_id: str
    account_id: str
    trader_id: str
    instrument_id: str
    side: Side
    price: Decimal
    remaining: int
    seq: int
    order_type: OrderType


class _Book:
    def __init__(self) -> None:
        self.bids: list[RestingOrder] = []  # best (highest) first
        self.asks: list[RestingOrder] = []  # best (lowest) first

    def side_list(self, side: Side) -> list[RestingOrder]:
        return self.bids if side is Side.BUY else self.asks

    def insert(self, order: RestingOrder) -> None:
        if order.side is Side.BUY:
            insort(self.bids, order, key=lambda o: (-o.price, o.seq))
        else:
            insort(self.asks, order, key=lambda o: (o.price, o.seq))

    def remove(self, order: RestingOrder) -> None:
        self.side_list(order.side).remove(order)


def _crosses(side: Side, price: Decimal, resting_price: Decimal) -> bool:
    return price >= resting_price if side is Side.BUY else price <= resting_price


class MarketEngine:
    """Order books for every instrument; every action returns the events it produced."""

    def __init__(self, reference: ReferenceData, seed: int, source: str) -> None:
        self.source = source
        self.instruments = {i.instrument_id: i for i in reference.instruments}
        self._group_of = {a.account_id: a.group_id for a in reference.accounts}
        self.books = {i.instrument_id: _Book() for i in reference.instruments}
        self.last_price = {i.instrument_id: i.reference_price for i in reference.instruments}
        self.orders: dict[str, RestingOrder] = {}
        self.events: list[Event] = []
        self._ids = random.Random(f"{seed}:ids")
        self._order_seq = 0
        self._match_seq = 0
        self._exec_seq = 0
        self._clock = datetime.min.replace(tzinfo=UTC)

    # -- helpers -----------------------------------------------------------------------

    def _at(self, ts: datetime) -> datetime:
        """Event time never runs backwards, so a later action cannot precede its cause."""
        return max(ts, self._clock)

    def _event_id(self) -> UUID:
        return UUID(int=self._ids.getrandbits(128), version=4)

    def _emit(self, event: Event) -> Event:
        self.events.append(event)
        self._clock = max(self._clock, event.event_ts)
        return event

    def _related(self, account_a: str, account_b: str) -> bool:
        if account_a == account_b:
            return True
        group = self._group_of.get(account_a)
        return group is not None and group == self._group_of.get(account_b)

    def _order_fields(self, ts: datetime, order: RestingOrder, price: Decimal, quantity: int):
        instrument = self.instruments[order.instrument_id]
        return {
            "event_id": self._event_id(),
            "schema_version": SCHEMA_VERSION,
            "event_ts": ts,
            "source": self.source,
            "account_id": order.account_id,
            "trader_id": order.trader_id,
            "instrument_id": order.instrument_id,
            "order_id": order.order_id,
            "side": order.side,
            "price": price,
            "quantity": quantity,
            "currency": instrument.currency,
            "exchange": instrument.exchange,
            "order_type": order.order_type,
        }

    def is_resting(self, order_id: str) -> bool:
        return order_id in self.orders

    def best_bid(self, instrument_id: str) -> Decimal | None:
        bids = self.books[instrument_id].bids
        return bids[0].price if bids else None

    def best_ask(self, instrument_id: str) -> Decimal | None:
        asks = self.books[instrument_id].asks
        return asks[0].price if asks else None

    # -- actions -----------------------------------------------------------------------

    def submit(
        self,
        ts: datetime,
        account_id: str,
        trader_id: str,
        instrument_id: str,
        side: Side,
        quantity: int,
        price: Decimal | None = None,
        order_type: OrderType = OrderType.LIMIT,
    ) -> tuple[str, list[Event]]:
        """Enter an order. Returns its id and every event produced, in order."""
        if order_type is OrderType.LIMIT and price is None:
            raise ValueError("a limit order needs a price")
        ts = self._at(ts)
        self._order_seq += 1
        order = RestingOrder(
            order_id=f"ORD-{self._order_seq:08d}",
            account_id=account_id,
            trader_id=trader_id,
            instrument_id=instrument_id,
            side=side,
            # A market order carries the last traded price as its indicative price.
            price=price if price is not None else self.last_price[instrument_id],
            remaining=quantity,
            seq=self._order_seq,
            order_type=order_type,
        )
        emitted: list[Event] = [
            self._emit(OrderNew(**self._order_fields(ts, order, order.price, quantity)))
        ]

        book = self.books[instrument_id]
        opposite = book.side_list(side.opposite)
        for resting in list(opposite):  # best price first
            if order.remaining == 0:
                break
            if order_type is OrderType.LIMIT and not _crosses(side, order.price, resting.price):
                break
            if self._related(order.account_id, resting.account_id):
                continue  # self-trade prevention
            traded = min(order.remaining, resting.remaining)
            emitted.extend(self._execute(ts, order, resting, traded))
            if resting.remaining == 0:
                book.remove(resting)
                del self.orders[resting.order_id]

        if order.remaining > 0:
            ts = self._at(ts)  # a remainder is cancelled after the fills that preceded it
            still_crossing = bool(opposite) and _crosses(side, order.price, opposite[0].price)
            if order_type is OrderType.LIMIT and not still_crossing:
                book.insert(order)
                self.orders[order.order_id] = order
            else:
                # Unfilled market remainder, or a limit blocked only by self-trade prevention.
                cancel = OrderCancel(**self._order_fields(ts, order, order.price, order.remaining))
                emitted.append(self._emit(cancel))
        return order.order_id, emitted

    def _execute(
        self, ts: datetime, aggressor: RestingOrder, resting: RestingOrder, quantity: int
    ) -> list[Event]:
        price = resting.price
        self._match_seq += 1
        match_id = f"MT-{self._match_seq:08d}"
        events: list[Event] = []
        for order in (aggressor, resting):
            self._exec_seq += 1
            events.append(
                self._emit(
                    TradeExecution(
                        **self._order_fields(ts + EXECUTION_DELAY, order, price, quantity),
                        trade_id=f"TX-{self._exec_seq:08d}",
                        match_id=match_id,
                    )
                )
            )
            order.remaining -= quantity
        self.last_price[aggressor.instrument_id] = price
        return events

    def cancel(self, ts: datetime, order_id: str) -> list[Event]:
        """Cancel the open quantity of a resting order. Returns nothing if it is not resting."""
        order = self.orders.pop(order_id, None)
        if order is None:
            return []
        ts = self._at(ts)
        self.books[order.instrument_id].remove(order)
        return [
            self._emit(OrderCancel(**self._order_fields(ts, order, order.price, order.remaining)))
        ]

    def modify(self, ts: datetime, order_id: str, price: Decimal, quantity: int) -> list[Event]:
        """Change a resting order's price and open quantity. The price never crosses the book."""
        order = self.orders.get(order_id)
        if order is None:
            return []
        ts = self._at(ts)
        instrument = self.instruments[order.instrument_id]
        opposite = self.books[order.instrument_id].side_list(order.side.opposite)
        if opposite and _crosses(order.side, price, opposite[0].price):
            step = -instrument.tick_size if order.side is Side.BUY else instrument.tick_size
            price = opposite[0].price + step
        price = max(price, instrument.tick_size)
        if price == order.price and quantity == order.remaining:
            return []
        loses_priority = price != order.price or quantity > order.remaining
        book = self.books[order.instrument_id]
        if loses_priority:
            book.remove(order)
            self._order_seq += 1
            order.seq = self._order_seq
        order.price, order.remaining = price, quantity
        if loses_priority:
            book.insert(order)
        return [self._emit(OrderModify(**self._order_fields(ts, order, price, quantity)))]

    def quote(self, ts: datetime, instrument_id: str) -> Event:
        """Emit a market price update from the current top of book."""
        ts = self._at(ts)
        instrument = self.instruments[instrument_id]
        last = self.last_price[instrument_id]
        bid = self.best_bid(instrument_id) or max(instrument.tick_size, last - instrument.tick_size)
        ask = self.best_ask(instrument_id) or last + instrument.tick_size
        if ask < bid:  # cannot happen with the crossing guard, but never emit an invalid quote
            bid, ask = last - instrument.tick_size, last + instrument.tick_size
        return self._emit(
            MarketPrice(
                event_id=self._event_id(),
                schema_version=SCHEMA_VERSION,
                event_ts=ts,
                source=self.source,
                instrument_id=instrument_id,
                bid=bid,
                ask=ask,
                last_price=last,
                currency=instrument.currency,
                exchange=instrument.exchange,
            )
        )
