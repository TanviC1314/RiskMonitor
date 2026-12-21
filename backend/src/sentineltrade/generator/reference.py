"""Synthetic reference data: accounts, traders and instruments.

Everything here is invented. Instrument symbols start with `SIM` and exchanges are fictional,
so no generated value refers to a real security or venue.
"""

from __future__ import annotations

import math
import random
import string
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from sentineltrade.common.events import Identifier


class AccountType(StrEnum):
    HEDGE_FUND = "HEDGE_FUND"
    ASSET_MANAGER = "ASSET_MANAGER"
    PROPRIETARY = "PROPRIETARY"
    BROKER_DEALER = "BROKER_DEALER"
    RETAIL = "RETAIL"


# Fictional venues, each quoting in one currency.
VENUES: tuple[tuple[str, str], ...] = (("SIMEU", "EUR"), ("SIMUS", "USD"), ("SIMUK", "GBP"))
DESKS: tuple[str, ...] = ("EQUITIES", "DERIVATIVES", "ARBITRAGE", "MARKET_MAKING")
ORDER_SIZES: tuple[int, ...] = (100, 250, 500, 1000, 2000)


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Account(_Model):
    account_id: Identifier
    group_id: Identifier | None  # accounts sharing a group are simulated as related
    account_type: AccountType
    base_currency: str


class Trader(_Model):
    trader_id: Identifier
    account_id: Identifier
    desk: str


class Instrument(_Model):
    instrument_id: Identifier
    symbol: str
    currency: str
    exchange: str
    tick_size: Decimal
    reference_price: Decimal
    average_order_size: int


class ReferenceData(_Model):
    accounts: tuple[Account, ...]
    traders: tuple[Trader, ...]
    instruments: tuple[Instrument, ...]

    def traders_of(self, account_id: str) -> tuple[Trader, ...]:
        return tuple(t for t in self.traders if t.account_id == account_id)


def _tick_size(price: float) -> Decimal:
    return Decimal("0.01") if price < 200 else Decimal("0.05")


def _round_to_tick(price: float, tick: Decimal) -> Decimal:
    ticks = round(Decimal(str(price)) / tick)
    return max(tick, ticks * tick)


def generate_reference_data(
    seed: int,
    n_accounts: int = 50,
    n_instruments: int = 10,
    related_fraction: float = 0.1,
    max_traders_per_account: int = 3,
) -> ReferenceData:
    """Build deterministic reference data. The same arguments always give the same result."""
    if n_accounts < 2:
        raise ValueError("n_accounts must be at least 2")
    if n_instruments < 1:
        raise ValueError("n_instruments must be at least 1")
    if not 0 <= related_fraction <= 1:
        raise ValueError("related_fraction must be between 0 and 1")
    if max_traders_per_account < 1:
        raise ValueError("max_traders_per_account must be at least 1")

    rng = random.Random(f"{seed}:reference")

    # Related accounts: a share of accounts is placed into groups of two or three.
    group_of: dict[int, str] = {}
    related_target = int(n_accounts * related_fraction)
    members = rng.sample(range(n_accounts), k=related_target)
    group_no, i = 0, 0
    while len(members) - i >= 2:
        size = min(rng.choice((2, 2, 3)), len(members) - i)
        group_no += 1
        for index in members[i : i + size]:
            group_of[index] = f"GRP-{group_no:03d}"
        i += size

    accounts = tuple(
        Account(
            account_id=f"ACC-{n:06d}",
            group_id=group_of.get(n - 1),
            account_type=rng.choices(list(AccountType), weights=[15, 25, 15, 10, 35], k=1)[0],
            base_currency=rng.choice(VENUES)[1],
        )
        for n in range(1, n_accounts + 1)
    )

    traders: list[Trader] = []
    for account in accounts:
        for _ in range(rng.randint(1, max_traders_per_account)):
            traders.append(
                Trader(
                    trader_id=f"TRD-{len(traders) + 1:05d}",
                    account_id=account.account_id,
                    desk=rng.choice(DESKS),
                )
            )

    symbols: set[str] = set()
    instruments: list[Instrument] = []
    for n in range(1, n_instruments + 1):
        while True:
            symbol = "SIM" + "".join(rng.choices(string.ascii_uppercase, k=3))
            if symbol not in symbols:
                symbols.add(symbol)
                break
        exchange, currency = rng.choice(VENUES)
        price = math.exp(rng.uniform(math.log(5), math.log(400)))
        tick = _tick_size(price)
        instruments.append(
            Instrument(
                instrument_id=f"INS-{n:03d}",
                symbol=symbol,
                currency=currency,
                exchange=exchange,
                tick_size=tick,
                reference_price=_round_to_tick(price, tick),
                average_order_size=rng.choice(ORDER_SIZES),
            )
        )

    return ReferenceData(accounts=accounts, traders=tuple(traders), instruments=tuple(instruments))
