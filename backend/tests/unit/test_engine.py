from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from sentineltrade.common.events import (
    EventType,
    OrderCancel,
    OrderModify,
    OrderType,
    Side,
    TradeExecution,
)
from sentineltrade.generator.engine import MarketEngine
from sentineltrade.generator.reference import (
    Account,
    AccountType,
    Instrument,
    ReferenceData,
    Trader,
)

T0 = datetime(2026, 1, 15, 9, 0, tzinfo=UTC)
INS = "INS-001"


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


@pytest.fixture
def engine():
    accounts = tuple(
        Account(
            account_id=f"ACC-{n}",
            group_id="GRP-1" if n in (2, 3) else None,
            account_type=AccountType.HEDGE_FUND,
            base_currency="EUR",
        )
        for n in (1, 2, 3, 4)
    )
    traders = tuple(
        Trader(trader_id=f"TRD-{n}", account_id=f"ACC-{n}", desk="EQUITIES") for n in (1, 2, 3, 4)
    )
    instrument = Instrument(
        instrument_id=INS,
        symbol="SIMAAA",
        currency="EUR",
        exchange="SIMEU",
        tick_size=Decimal("0.01"),
        reference_price=Decimal("100.00"),
        average_order_size=500,
    )
    reference = ReferenceData(accounts=accounts, traders=traders, instruments=(instrument,))
    return MarketEngine(reference, seed=1, source="test")


def put(engine, n, side, qty, price, ts=0, order_type=OrderType.LIMIT):
    price = None if price is None else Decimal(price)
    return engine.submit(at(ts), f"ACC-{n}", f"TRD-{n}", INS, side, qty, price, order_type)


def executions(events):
    return [e for e in events if isinstance(e, TradeExecution)]


def test_resting_order_does_not_trade_until_crossed(engine):
    _, events = put(engine, 1, Side.BUY, 100, "99.00")
    assert [e.event_type for e in events] == [EventType.ORDER_NEW]
    assert engine.best_bid(INS) == Decimal("99.00")


def test_cross_produces_two_executions_at_the_resting_price(engine):
    put(engine, 1, Side.BUY, 100, "99.00")
    _, events = put(engine, 4, Side.SELL, 100, "98.50", ts=1)
    first, second = executions(events)
    assert {first.side, second.side} == {Side.BUY, Side.SELL}
    assert first.price == second.price == Decimal("99.00")
    assert first.quantity == second.quantity == 100
    assert first.match_id == second.match_id
    assert first.trade_id != second.trade_id
    assert engine.best_bid(INS) is None


def test_price_priority_then_time_priority(engine):
    put(engine, 1, Side.SELL, 100, "101.00", ts=0)
    put(engine, 4, Side.SELL, 100, "100.50", ts=1)
    put(engine, 1, Side.SELL, 100, "100.50", ts=2)
    _, events = put(engine, 2, Side.BUY, 250, "101.00", ts=3)
    fills = [(e.account_id, e.price, e.quantity) for e in executions(events) if e.side is Side.SELL]
    assert fills == [
        ("ACC-4", Decimal("100.50"), 100),  # best price, earliest
        ("ACC-1", Decimal("100.50"), 100),  # same price, later
        ("ACC-1", Decimal("101.00"), 50),  # next price level
    ]


def test_partial_fill_leaves_the_rest_resting(engine):
    put(engine, 1, Side.SELL, 300, "100.00")
    _, events = put(engine, 4, Side.BUY, 100, "100.00", ts=1)
    assert sum(e.quantity for e in executions(events)) == 200  # 100 per side
    assert engine.best_ask(INS) == Decimal("100.00")
    resting = engine.books[INS].asks[0]
    assert resting.remaining == 200


def test_same_account_orders_never_match(engine):
    put(engine, 1, Side.SELL, 100, "100.00")
    _, events = put(engine, 1, Side.BUY, 100, "100.00", ts=1)
    assert executions(events) == []
    # the buy would rest on a crossed book, so it is cancelled instead
    assert isinstance(events[-1], OrderCancel)
    assert engine.best_bid(INS) is None


def test_accounts_in_the_same_group_never_match(engine):
    put(engine, 2, Side.SELL, 100, "100.00")
    _, events = put(engine, 3, Side.BUY, 100, "100.00", ts=1)
    assert executions(events) == []


def test_self_trade_prevention_skips_to_the_next_order(engine):
    put(engine, 1, Side.SELL, 100, "100.00", ts=0)
    put(engine, 4, Side.SELL, 100, "100.10", ts=1)
    _, events = put(engine, 1, Side.BUY, 100, "100.10", ts=2)
    fills = executions(events)
    assert [e.account_id for e in fills] == ["ACC-1", "ACC-4"]
    assert all(e.price == Decimal("100.10") for e in fills)


def test_market_order_remainder_is_cancelled(engine):
    put(engine, 1, Side.SELL, 100, "100.00")
    _, events = put(engine, 4, Side.BUY, 250, None, ts=1, order_type=OrderType.MARKET)
    assert sum(e.quantity for e in executions(events)) == 200
    cancel = events[-1]
    assert isinstance(cancel, OrderCancel)
    assert cancel.quantity == 150
    assert not engine.is_resting(cancel.order_id)


def test_market_order_on_empty_book_is_fully_cancelled(engine):
    _, events = put(engine, 4, Side.BUY, 100, None, order_type=OrderType.MARKET)
    assert [e.event_type for e in events] == [EventType.ORDER_NEW, EventType.ORDER_CANCEL]
    assert events[0].price == Decimal("100.00")  # indicative price: last traded


def test_cancel_reports_the_open_quantity_and_removes_the_order(engine):
    order_id, _ = put(engine, 1, Side.SELL, 300, "100.00")
    put(engine, 4, Side.BUY, 100, "100.00", ts=1)
    (cancel,) = engine.cancel(at(2), order_id)
    assert cancel.quantity == 200
    assert engine.best_ask(INS) is None
    assert engine.cancel(at(3), order_id) == []  # already gone


def test_modify_changes_price_and_loses_time_priority(engine):
    first, _ = put(engine, 1, Side.BUY, 100, "99.00", ts=0)
    put(engine, 4, Side.BUY, 100, "99.00", ts=1)
    (modified,) = engine.modify(at(2), first, Decimal("99.00"), 150)  # size up: loses priority
    assert isinstance(modified, OrderModify) and modified.quantity == 150
    assert [o.account_id for o in engine.books[INS].bids] == ["ACC-4", "ACC-1"]


def test_modify_that_would_cross_is_clamped_to_one_tick_inside_the_book(engine):
    put(engine, 4, Side.SELL, 100, "100.00")
    order_id, _ = put(engine, 1, Side.BUY, 100, "99.00", ts=1)
    (modified,) = engine.modify(at(2), order_id, Decimal("101.00"), 100)
    assert modified.price == Decimal("99.99")
    assert executions([modified]) == []


def test_modify_with_no_change_emits_nothing(engine):
    order_id, _ = put(engine, 1, Side.BUY, 100, "99.00")
    assert engine.modify(at(1), order_id, Decimal("99.00"), 100) == []


def test_event_time_never_runs_backwards(engine):
    put(engine, 1, Side.SELL, 100, "100.00", ts=10)
    _, events = put(engine, 4, Side.BUY, 100, "100.00", ts=5)  # asked for an earlier time
    stamps = [e.event_ts for e in engine.events]
    assert stamps == sorted(stamps)
    assert all(e.event_ts >= at(10) for e in events)
