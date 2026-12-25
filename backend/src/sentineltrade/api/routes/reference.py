"""Accounts and instruments."""

from __future__ import annotations

from decimal import Decimal

from fastapi import APIRouter
from pydantic import BaseModel
from sqlalchemy import Column, Connection, Select, select

from sentineltrade.api.deps import Database, IdPath
from sentineltrade.api.errors import not_found
from sentineltrade.api.pagination import Cursor, Limit, Page, decode_cursor, encode_cursor
from sentineltrade.db.schema import account, instrument, trader

router = APIRouter(prefix="/api/v1", tags=["reference data"])


class Account(BaseModel):
    account_id: str
    group_id: str | None
    account_type: str
    base_currency: str


class Trader(BaseModel):
    trader_id: str
    desk: str


class AccountDetail(Account):
    traders: list[Trader]


class Instrument(BaseModel):
    instrument_id: str
    symbol: str
    currency: str
    exchange: str
    tick_size: Decimal
    reference_price: Decimal
    average_order_size: int


def _page(database: Connection, query: Select, key: Column, model, limit: int, cursor: str | None):
    if cursor is not None:
        query = query.where(key > decode_cursor(cursor, str)[0])
    rows = database.execute(query.order_by(key).limit(limit + 1)).mappings().all()
    items = [model.model_validate(dict(row)) for row in rows[:limit]]
    next_cursor = encode_cursor(rows[limit - 1][key.name]) if len(rows) > limit else None
    return Page(items=items, next_cursor=next_cursor)


@router.get("/accounts")
def list_accounts(database: Database, limit: Limit = 100, cursor: Cursor = None) -> Page[Account]:
    return _page(database, select(account), account.c.account_id, Account, limit, cursor)


@router.get("/accounts/{account_id}")
def get_account(database: Database, account_id: IdPath) -> AccountDetail:
    query = select(account).where(account.c.account_id == account_id)
    row = database.execute(query).mappings().first()
    if row is None:
        raise not_found("account")
    traders = database.execute(
        select(trader.c.trader_id, trader.c.desk)
        .where(trader.c.account_id == account_id)
        .order_by(trader.c.trader_id)
    ).mappings()
    return AccountDetail(**row, traders=[Trader(**t) for t in traders])


@router.get("/instruments")
def list_instruments(
    database: Database, limit: Limit = 100, cursor: Cursor = None
) -> Page[Instrument]:
    key = instrument.c.instrument_id
    return _page(database, select(instrument), key, Instrument, limit, cursor)


@router.get("/instruments/{instrument_id}")
def get_instrument(database: Database, instrument_id: IdPath) -> Instrument:
    query = select(instrument).where(instrument.c.instrument_id == instrument_id)
    row = database.execute(query).mappings().first()
    if row is None:
        raise not_found("instrument")
    return Instrument.model_validate(dict(row))
