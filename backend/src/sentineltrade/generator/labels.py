"""Ground-truth labels for injected scenarios.

Labels exist only to evaluate detectors. They are written to a separate file and never travel
on the event stream, so a detector cannot read them.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from sentineltrade.common.events import Event, OrderNew


class ScenarioCategory(StrEnum):
    SPOOFING = "SPOOFING"
    LAYERING = "LAYERING"
    WASH_TRADING = "WASH_TRADING"
    UNUSUAL_ACTIVITY = "UNUSUAL_ACTIVITY"
    PRE_ANNOUNCEMENT = "PRE_ANNOUNCEMENT"


class ScenarioLabel(BaseModel):
    """One injected scenario instance.

    `account_ids` are the accounts the scenario is about, not their counterparties.
    `event_ids` lists the events the script itself produced, including executions against
    other accounts. `order_ids` names every order the
    scenario entered, so fills that arrived later from normal flow can still be traced.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    scenario_id: str
    category: ScenarioCategory
    account_ids: tuple[str, ...]
    instrument_id: str
    start_ts: datetime
    end_ts: datetime
    order_ids: tuple[str, ...]
    event_ids: tuple[UUID, ...]
    description: str


class LabelBuilder:
    """Collects the events of a scenario while it runs, then builds its label."""

    def __init__(
        self,
        scenario_id: str,
        category: ScenarioCategory,
        account_ids: tuple[str, ...],
        instrument_id: str,
        description: str,
    ) -> None:
        self.scenario_id = scenario_id
        self.category = category
        self.instrument_id = instrument_id
        self.description = description
        self._accounts = account_ids
        self._orders: dict[str, None] = {}
        self._event_ids: list[UUID] = []
        self._timestamps: list[datetime] = []

    def record(self, events: Iterable[Event]) -> None:
        for event in events:
            self._event_ids.append(event.event_id)
            self._timestamps.append(event.event_ts)
            if isinstance(event, OrderNew):
                self._orders[event.order_id] = None

    def build(self) -> ScenarioLabel:
        return ScenarioLabel(
            scenario_id=self.scenario_id,
            category=self.category,
            account_ids=self._accounts,
            instrument_id=self.instrument_id,
            start_ts=min(self._timestamps),
            end_ts=max(self._timestamps),
            order_ids=tuple(self._orders),
            event_ids=tuple(self._event_ids),
            description=self.description,
        )
