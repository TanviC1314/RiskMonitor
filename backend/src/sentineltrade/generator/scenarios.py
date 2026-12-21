"""Scripted suspicious scenarios, injected into the same simulation as normal flow.

Scenarios place their orders through the matching engine, so they interact with the real book:
they can be partly filled, and their executions have genuine counterparties.

Each scenario is a *simulated pattern for testing detectors*. It is not evidence that any real
behaviour is abusive.
"""

from __future__ import annotations

import random
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from sentineltrade.common.events import OrderType, Side
from sentineltrade.generator.labels import LabelBuilder, ScenarioCategory

if TYPE_CHECKING:
    from sentineltrade.generator.flow import Simulation

# Time between the start of one cycle and the start of the next, at most.
_SPOOF_CYCLE_SECONDS = 20.0
_EDGE_MARGIN_SECONDS = 5.0


def schedule_spoofing(sim: Simulation, count: int, cycles: int) -> None:
    """Schedule `count` spoofing scenarios of `cycles` repeated cycles each.

    One cycle: a large order is placed near the top of one side of the book, a smaller order is
    sent on the opposite side and executes, then the large order is cancelled within seconds.
    """
    if count == 0:
        return
    duration = sim.config.duration_seconds
    latest_start = duration - cycles * _SPOOF_CYCLE_SECONDS - _EDGE_MARGIN_SECONDS
    if latest_start <= _EDGE_MARGIN_SECONDS:
        raise ValueError(
            f"duration_seconds is too short for {cycles} spoofing cycles; "
            f"need more than {cycles * _SPOOF_CYCLE_SECONDS + 2 * _EDGE_MARGIN_SECONDS:.0f}"
        )
    rng = random.Random(f"{sim.config.seed}:scenarios:spoofing")
    for number in range(1, count + 1):
        start = rng.uniform(_EDGE_MARGIN_SECONDS, latest_start)
        scenario_id = f"SCN-SPOOF-{number:03d}"
        sim.schedule(start, _SpoofingRun(scenario_id, cycles, rng).begin)


class _SpoofingRun:
    def __init__(self, scenario_id: str, cycles: int, rng: random.Random) -> None:
        self.scenario_id = scenario_id
        self.cycles_left = cycles
        self.rng = rng
        self.account_id = ""
        self.trader_id = ""
        self.instrument_id = ""
        self.side = Side.BUY
        self.builder: LabelBuilder | None = None

    # Called by the simulation scheduler ------------------------------------------------

    def begin(self, sim: Simulation, ts: datetime) -> None:
        choice = self._choose(sim)
        if choice is None:
            sim.skipped_scenarios += 1
            return
        self.account_id, self.instrument_id, self.side = choice
        self.trader_id = sim.pick_trader(self.account_id)
        self.builder = LabelBuilder(
            self.scenario_id,
            ScenarioCategory.SPOOFING,
            (self.account_id,),
            self.instrument_id,
            "Large orders placed near the top of the book and cancelled within seconds while "
            "the same account executes on the opposite side (simulated pattern).",
        )
        sim.label_builders.append(self.builder)
        self._cycle(sim, ts)

    # Internals ------------------------------------------------------------------------

    def _choose(self, sim: Simulation) -> tuple[str, str, Side] | None:
        """Pick an account, instrument and side with enough other-account liquidity to trade."""
        account_ids = [a.account_id for a in sim.reference.accounts]
        for _ in range(20):
            account_id = self.rng.choice(account_ids)
            instrument_id = self.rng.choice(sim.instrument_ids)
            side = self.rng.choice((Side.BUY, Side.SELL))
            # The opposite-side order trades against orders resting on the same side as the
            # large order, so that is where other accounts' liquidity is needed.
            own_side = sim.engine.books[instrument_id].side_list(side)
            others = [o for o in own_side if o.account_id != account_id]
            if len(others) >= 2:
                return account_id, instrument_id, side
        return None

    def _cycle(self, sim: Simulation, ts: datetime) -> None:
        assert self.builder is not None
        engine = sim.engine
        instrument = engine.instruments[self.instrument_id]
        book = engine.books[self.instrument_id]
        own_side = book.side_list(self.side)
        step = instrument.tick_size if self.side is Side.BUY else -instrument.tick_size

        # Large order, one tick better than the best price when that does not cross. If the
        # side has emptied since the scenario began, anchor on the last traded price instead.
        best = own_side[0].price if own_side else engine.last_price[self.instrument_id] - step
        improved = best + step
        opposite = book.side_list(self.side.opposite)
        crosses = bool(opposite) and (
            improved >= opposite[0].price
            if self.side is Side.BUY
            else improved <= opposite[0].price
        )
        price: Decimal = best if crosses else improved
        quantity = round(instrument.average_order_size * self.rng.uniform(8, 15) / 10) * 10
        spoof_id, events = engine.submit(
            ts, self.account_id, self.trader_id, self.instrument_id, self.side, quantity, price
        )
        self.builder.record(events)
        sim.protected_orders.add(spoof_id)

        genuine_delay = self.rng.uniform(0.5, 1.5)
        cancel_delay = genuine_delay + self.rng.uniform(1.5, 4.0)
        sim.schedule_after(ts, genuine_delay, lambda s, t: self._genuine_leg(s, t))
        sim.schedule_after(ts, cancel_delay, lambda s, t: self._cancel(s, t, spoof_id))

    def _genuine_leg(self, sim: Simulation, ts: datetime) -> None:
        """A smaller order on the opposite side that actually trades."""
        assert self.builder is not None
        instrument = sim.engine.instruments[self.instrument_id]
        quantity = max(
            10, round(instrument.average_order_size * self.rng.uniform(0.3, 1.0) / 10) * 10
        )
        _, events = sim.engine.submit(
            ts,
            self.account_id,
            self.trader_id,
            self.instrument_id,
            self.side.opposite,
            quantity,
            None,
            OrderType.MARKET,
        )
        self.builder.record(events)

    def _cancel(self, sim: Simulation, ts: datetime, spoof_order_id: str) -> None:
        assert self.builder is not None
        self.builder.record(sim.engine.cancel(ts, spoof_order_id))
        sim.protected_orders.discard(spoof_order_id)
        self.cycles_left -= 1
        if self.cycles_left > 0:
            sim.schedule_after(ts, self.rng.uniform(4.0, 8.0), self._cycle)
