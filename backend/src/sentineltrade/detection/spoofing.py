"""Spoofing indicators: a large limit order, cancelled quickly and barely filled, while the
same account executes on the opposite side.

The detector accepts events in any order, because Kafka does not order records across topics.
It judges an order only once the caller says that event time has passed the end of the order's
window. All reasoning uses event time.

A detection is a reason for a person to look, not evidence of misconduct.
"""

from __future__ import annotations

from bisect import bisect_left, insort
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from statistics import median

from sentineltrade.common.events import (
    Event,
    OrderCancel,
    OrderModify,
    OrderNew,
    OrderType,
    Side,
    TradeExecution,
)
from sentineltrade.detection.config import SpoofingConfig, SpoofingParameters

RULE_ID = "SPOOFING"
RULE_VERSION = 1


@dataclass(frozen=True)
class SpoofingDetection:
    account_id: str
    instrument_id: str
    side: Side
    order_id: str
    quantity: int
    median_quantity: float
    large_since: datetime
    cancelled_at: datetime
    filled_quantity: int
    opposite_quantity: int
    prior_cycles: int
    parameters: SpoofingParameters
    order_events: tuple[Event, ...]  # the large order: entry, changes, fills, cancellation
    opposite_executions: tuple[TradeExecution, ...]

    @property
    def size_ratio(self) -> float:
        return self.quantity / self.median_quantity

    @property
    def filled_fraction(self) -> float:
        return self.filled_quantity / self.quantity

    @property
    def cancel_seconds(self) -> float:
        return (self.cancelled_at - self.large_since).total_seconds()


@dataclass
class _Order:
    entry: OrderNew | None = None
    changes: list[OrderModify] = field(default_factory=list)
    fills: list[TradeExecution] = field(default_factory=list)
    cancel: OrderCancel | None = None
    last_ts: datetime | None = None

    def events(self) -> list[Event]:
        known = [self.entry, *self.changes, *self.fills, self.cancel]
        return sorted((e for e in known if e is not None), key=lambda e: e.event_ts)


class SpoofingDetector:
    def __init__(self, config: SpoofingConfig | None = None) -> None:
        self.config = config or SpoofingConfig()
        self._orders: dict[str, _Order] = defaultdict(_Order)
        self._pending: set[str] = set()  # cancelled orders that have not been judged yet
        # instrument -> (time, order_id, quantity) of new orders, for the size baseline
        self._sizes: dict[str, list[tuple[datetime, str, int]]] = defaultdict(list)
        self._executions: dict[tuple[str, str], list[TradeExecution]] = defaultdict(list)
        self._history: dict[tuple[str, str], list[datetime]] = defaultdict(list)
        self._seen: set = set()

    def add(self, event: Event) -> None:
        """Take in one order or execution event. Repeats and other event types are ignored."""
        if not isinstance(event, OrderNew | OrderModify | OrderCancel | TradeExecution):
            return
        if event.event_id in self._seen:
            return
        self._seen.add(event.event_id)

        order = self._orders[event.order_id]
        order.last_ts = max(order.last_ts or event.event_ts, event.event_ts)
        if isinstance(event, OrderNew):
            order.entry = event
            insort(
                self._sizes[event.instrument_id], (event.event_ts, event.order_id, event.quantity)
            )
        elif isinstance(event, OrderModify):
            order.changes.append(event)
        elif isinstance(event, OrderCancel):
            order.cancel = event
            self._pending.add(event.order_id)
        else:
            order.fills.append(event)
            self._executions[(event.account_id, event.instrument_id)].append(event)

    def evaluate(self, until: datetime | None = None) -> list[SpoofingDetection]:
        """Judge cancelled orders whose window has closed by `until`. None judges all of them."""
        due = []
        for order_id in self._pending:
            order = self._orders[order_id]
            parameters = self.config.for_instrument(order.cancel.instrument_id)
            closes = order.cancel.event_ts + timedelta(seconds=parameters.opposite_window_seconds)
            if until is None or closes <= until:
                due.append((order.cancel.event_ts, order_id))

        detections = []
        for _, order_id in sorted(due):  # event order, so repetition counts are deterministic
            order = self._orders[order_id]
            if order.entry is None:
                if until is None:
                    self._pending.discard(order_id)
                continue  # the entry may still arrive
            self._pending.discard(order_id)
            detection = self._judge(order_id, order)
            if detection is not None:
                detections.append(detection)
        return detections

    def prune(self, before: datetime) -> None:
        """Forget what no order judged from `before` onwards can need."""
        stale = [k for k, o in self._orders.items() if o.last_ts < before]
        for order_id in stale:
            order = self._orders.pop(order_id)
            self._pending.discard(order_id)
            self._seen.difference_update(e.event_id for e in order.events())
        for sizes in self._sizes.values():
            del sizes[: bisect_left(sizes, (before,))]
        for executions in self._executions.values():
            executions[:] = [e for e in executions if e.event_ts >= before]
        for history in self._history.values():
            del history[: bisect_left(history, before)]

    @property
    def retention(self) -> timedelta:
        """How far behind the watermark events must be kept."""
        names = [None, *self.config.instrument_overrides]
        seconds = 0.0
        for name in names:
            p = self.config.for_instrument(name) if name else self.config.parameters
            seconds = max(
                seconds,
                max(p.baseline_window_seconds, p.repetition_window_seconds)
                + p.cancel_within_seconds
                + p.opposite_window_seconds,
            )
        return timedelta(seconds=seconds)

    def _judge(self, order_id: str, order: _Order) -> SpoofingDetection | None:
        entry, cancel = order.entry, order.cancel
        if entry.order_type is not OrderType.LIMIT:
            return None
        parameters = self.config.for_instrument(entry.instrument_id)

        # An order can be entered small and enlarged later, so size is judged at each step.
        steps = sorted([entry, *order.changes], key=lambda e: e.event_ts)
        large_since = baseline = None
        for step in steps:
            typical = self._typical_size(entry.instrument_id, step.event_ts, order_id, parameters)
            if typical is not None and step.quantity >= parameters.size_multiple * typical:
                large_since, baseline = step.event_ts, typical
                break
        if large_since is None:
            return None

        quantity = max(step.quantity for step in steps)
        if (cancel.event_ts - large_since).total_seconds() > parameters.cancel_within_seconds:
            return None
        filled = sum(fill.quantity for fill in order.fills)
        if filled / quantity > parameters.max_filled_fraction:
            return None

        window_end = cancel.event_ts + timedelta(seconds=parameters.opposite_window_seconds)
        opposite = sorted(
            (
                e
                for e in self._executions.get((entry.account_id, entry.instrument_id), ())
                if e.side is entry.side.opposite and entry.event_ts <= e.event_ts <= window_end
            ),
            key=lambda e: (e.event_ts, e.trade_id),
        )
        if not opposite:
            return None

        key = (entry.account_id, entry.instrument_id)
        since = cancel.event_ts - timedelta(seconds=parameters.repetition_window_seconds)
        prior = sum(since <= at < cancel.event_ts for at in self._history[key])
        insort(self._history[key], cancel.event_ts)

        return SpoofingDetection(
            account_id=entry.account_id,
            instrument_id=entry.instrument_id,
            side=entry.side,
            order_id=order_id,
            quantity=quantity,
            median_quantity=baseline,
            large_since=large_since,
            cancelled_at=cancel.event_ts,
            filled_quantity=filled,
            opposite_quantity=sum(e.quantity for e in opposite),
            prior_cycles=prior,
            parameters=parameters,
            order_events=tuple(order.events()),
            opposite_executions=tuple(opposite),
        )

    def _typical_size(
        self, instrument_id: str, at: datetime, order_id: str, parameters: SpoofingParameters
    ) -> float | None:
        """Median size of other new orders shortly before `at`, or None without enough history."""
        sizes = self._sizes.get(instrument_id, [])
        start = bisect_left(sizes, (at - timedelta(seconds=parameters.baseline_window_seconds),))
        end = bisect_left(sizes, (at,))
        quantities = [quantity for _, other, quantity in sizes[start:end] if other != order_id]
        if len(quantities) < parameters.min_baseline_orders:
            return None
        return float(median(quantities))
