"""Normal (non-suspicious) trading flow, driven through the matching engine."""

from __future__ import annotations

import heapq
import math
import random
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field

from sentineltrade.common.events import (
    SCHEMA_VERSION,
    AccountActivity,
    ActivityType,
    Event,
    OrderType,
    Side,
)
from sentineltrade.generator.engine import MarketEngine
from sentineltrade.generator.labels import LabelBuilder, ScenarioLabel
from sentineltrade.generator.reference import ReferenceData, generate_reference_data
from sentineltrade.generator.scenarios import schedule_spoofing

DEFAULT_START = datetime(2026, 1, 15, 9, 0, 0, tzinfo=UTC)


class FlowConfig(BaseModel):
    """Settings for one generation run. The same config always gives the same events."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    seed: int = 42
    n_accounts: int = Field(default=50, ge=2)
    n_instruments: int = Field(default=10, ge=1)
    related_fraction: float = Field(default=0.1, ge=0, le=1)
    start: datetime = DEFAULT_START
    duration_seconds: float = Field(default=60.0, gt=0)
    arrival_rate: float = Field(default=20.0, gt=0, description="order actions per second")
    cancel_share: float = Field(default=0.30, ge=0, le=1)
    modify_share: float = Field(default=0.08, ge=0, le=1)
    marketable_share: float = Field(default=0.15, ge=0, le=1)
    market_order_share: float = Field(default=0.05, ge=0, le=1)
    quote_interval_seconds: float = Field(default=5.0, gt=0)
    account_activity_per_hour: float = Field(default=2.0, ge=0)
    spoofing_scenarios: int = Field(default=0, ge=0)
    spoofing_cycles: int = Field(default=3, ge=1, le=10)

    @property
    def source(self) -> str:
        return f"generator-seed-{self.seed}"


class GenerationResult(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    reference: ReferenceData
    events: list[Event]
    labels: list[ScenarioLabel] = Field(default_factory=list)
    skipped_scenarios: int = 0


Action = Callable[["Simulation", datetime], None]


class Simulation:
    """Runs the normal flow and lets scenarios schedule scripted actions into it."""

    def __init__(self, config: FlowConfig, reference: ReferenceData | None = None) -> None:
        if config.cancel_share + config.modify_share >= 1:
            raise ValueError("cancel_share + modify_share must be below 1")
        self.config = config
        self.reference = reference or generate_reference_data(
            config.seed, config.n_accounts, config.n_instruments, config.related_fraction
        )
        self.engine = MarketEngine(self.reference, config.seed, config.source)
        self.rng = random.Random(f"{config.seed}:flow")
        self._scheduled: list[tuple[float, int, Action]] = []
        self._schedule_seq = 0
        self.label_builders: list[LabelBuilder] = []
        self.skipped_scenarios = 0
        # Orders owned by a scenario script; random normal-flow cancels and modifies skip them.
        self.protected_orders: set[str] = set()

        ref = self.reference
        self._instrument_ids = [i.instrument_id for i in ref.instruments]
        self._instrument_weights = [1 / (rank + 1) ** 0.8 for rank in range(len(ref.instruments))]
        self._account_ids = [a.account_id for a in ref.accounts]
        self._account_weights = [math.exp(self.rng.gauss(0, 1)) for _ in ref.accounts]
        self._traders: dict[str, list[str]] = {}
        for trader in ref.traders:
            self._traders.setdefault(trader.account_id, []).append(trader.trader_id)
        self._mid = {i.instrument_id: i.reference_price for i in ref.instruments}

    # -- scheduling --------------------------------------------------------------------

    def timestamp(self, seconds: float) -> datetime:
        return self.config.start + timedelta(milliseconds=round(seconds * 1000))

    @property
    def instrument_ids(self) -> list[str]:
        return self._instrument_ids

    def schedule_after(self, ts: datetime, delay_seconds: float, action: Action) -> None:
        """Run `action` a number of seconds after the given timestamp."""
        self.schedule((ts - self.config.start).total_seconds() + delay_seconds, action)

    def schedule(self, at_seconds: float, action: Action) -> None:
        """Run `action(simulation, timestamp)` at the given simulated time."""
        self._schedule_seq += 1
        heapq.heappush(self._scheduled, (at_seconds, self._schedule_seq, action))

    def _run_scheduled(self, until: float) -> None:
        while self._scheduled and self._scheduled[0][0] <= until:
            at, _, action = heapq.heappop(self._scheduled)
            action(self, self.timestamp(at))

    # -- random behaviour --------------------------------------------------------------

    def pick_trader(self, account_id: str) -> str:
        return self.rng.choice(self._traders[account_id])

    def order_quantity(self, instrument_id: str) -> int:
        size = self.engine.instruments[instrument_id].average_order_size
        return max(10, round(size * math.exp(self.rng.gauss(0, 0.6)) / 10) * 10)

    def _limit_price(self, instrument_id: str, side: Side, marketable: bool) -> Decimal:
        tick = self.engine.instruments[instrument_id].tick_size
        offset = 1 + int(self.rng.expovariate(1 / 3))
        # A buyer normally bids below the mid price; a marketable buyer bids above it.
        below = (side is Side.BUY) != marketable
        price = self._mid[instrument_id] + (-offset if below else offset) * tick
        return max(tick, price)

    def _drift_mid(self, instrument_id: str) -> None:
        instrument = self.engine.instruments[instrument_id]
        mid = self.engine.last_price[instrument_id]
        pull = 0.01 * math.log(float(instrument.reference_price) / float(mid))
        mid_value = float(mid) * math.exp(self.rng.gauss(pull, 0.0003))
        ticks = round(Decimal(str(mid_value)) / instrument.tick_size)
        self._mid[instrument_id] = max(instrument.tick_size, ticks * instrument.tick_size)

    def _new_order(self, ts: datetime, instrument_id: str) -> None:
        cfg = self.config
        account_id = self.rng.choices(self._account_ids, self._account_weights)[0]
        side = self.rng.choice((Side.BUY, Side.SELL))
        if self.rng.random() < cfg.market_order_share:
            order_type, price = OrderType.MARKET, None
        else:
            marketable = self.rng.random() < cfg.marketable_share
            order_type, price = OrderType.LIMIT, self._limit_price(instrument_id, side, marketable)
        self.engine.submit(
            ts,
            account_id,
            self.pick_trader(account_id),
            instrument_id,
            side,
            self.order_quantity(instrument_id),
            price,
            order_type,
        )

    def _cancel_or_modify(self, ts: datetime, instrument_id: str, modify: bool) -> bool:
        book = self.engine.books[instrument_id]
        resting = [o for o in book.bids + book.asks if o.order_id not in self.protected_orders]
        if not resting:
            return False
        order = self.rng.choice(resting)
        if not modify:
            self.engine.cancel(ts, order.order_id)
            return True
        tick = self.engine.instruments[instrument_id].tick_size
        shift = self.rng.choice((-2, -1, 1, 2)) * tick
        quantity = max(10, round(order.remaining * self.rng.choice((0.5, 1, 1, 1.5)) / 10) * 10)
        self.engine.modify(ts, order.order_id, order.price + shift, quantity)
        return True

    def _step(self, ts: datetime) -> None:
        cfg = self.config
        instrument_id = self.rng.choices(self._instrument_ids, self._instrument_weights)[0]
        self._drift_mid(instrument_id)
        roll = self.rng.random()
        handled = False
        if roll < cfg.cancel_share:
            handled = self._cancel_or_modify(ts, instrument_id, modify=False)
        elif roll < cfg.cancel_share + cfg.modify_share:
            handled = self._cancel_or_modify(ts, instrument_id, modify=True)
        if not handled:  # includes cancel or modify requested while the book is empty
            self._new_order(ts, instrument_id)

    def _account_activity(self) -> None:
        cfg = self.config
        if cfg.account_activity_per_hour == 0:
            return
        rate = cfg.account_activity_per_hour / 3600
        for account_id in self._account_ids:
            t = self.rng.expovariate(rate)
            while t <= cfg.duration_seconds:
                activity = self.rng.choices(list(ActivityType), weights=[40, 40, 5, 8, 7], k=1)[0]
                self.engine.events.append(
                    AccountActivity(
                        event_id=self.engine._event_id(),
                        schema_version=SCHEMA_VERSION,
                        event_ts=self.timestamp(t),
                        source=cfg.source,
                        account_id=account_id,
                        activity_type=activity,
                    )
                )
                t += self.rng.expovariate(rate)

    # -- run ---------------------------------------------------------------------------

    def _schedule_quotes(self, at_seconds: float) -> None:
        """Quote every instrument now, then again one interval later until the window ends."""
        if at_seconds > self.config.duration_seconds:
            return

        def quote_all(simulation: Simulation, ts: datetime) -> None:
            for instrument_id in simulation._instrument_ids:
                simulation.engine.quote(ts, instrument_id)
            simulation._schedule_quotes(at_seconds + simulation.config.quote_interval_seconds)

        self.schedule(at_seconds, quote_all)

    def run(self) -> GenerationResult:
        cfg = self.config
        self._schedule_quotes(0.0)
        schedule_spoofing(self, cfg.spoofing_scenarios, cfg.spoofing_cycles)
        t = 0.0
        while True:
            t += self.rng.expovariate(cfg.arrival_rate)
            if t > cfg.duration_seconds:
                break
            self._run_scheduled(t)
            self._step(self.timestamp(t))
        self._run_scheduled(math.inf)  # quotes stop at the end of the window; scenarios may not
        self._account_activity()
        events = sorted(self.engine.events, key=lambda e: e.event_ts)  # stable
        return GenerationResult(
            reference=self.reference,
            events=events,
            labels=[builder.build() for builder in self.label_builders],
            skipped_scenarios=self.skipped_scenarios,
        )


def generate_events(config: FlowConfig | None = None) -> GenerationResult:
    """Generate normal trading activity plus any scenarios the config asks for."""
    return Simulation(config or FlowConfig()).run()
