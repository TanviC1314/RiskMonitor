"""Measures the spoofing rule against labelled synthetic data.

    python -m sentineltrade.detection.evaluate

The metrics are those defined in docs/DETECTION_RULES.md. They describe how the rule behaves on
this generator's patterns and say nothing about real markets.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime

from sentineltrade.common.events import Event, OrderNew
from sentineltrade.detection.config import SpoofingConfig
from sentineltrade.detection.spoofing import RULE_ID, SpoofingDetection, SpoofingDetector
from sentineltrade.generator.flow import FlowConfig, generate_events
from sentineltrade.generator.labels import ScenarioLabel

WINDOW_SECONDS = 60
# Development and tests used low seeds and 101; these were set aside for measurement.
FIRST_SEED, SEED_COUNT = 1000, 20


@dataclass(frozen=True)
class Counts:
    alerts: int = 0
    true_alerts: int = 0
    scenarios: int = 0
    found_scenarios: int = 0
    benign_windows: int = 0
    flagged_benign_windows: int = 0

    def __add__(self, other: Counts) -> Counts:
        theirs = vars(other)
        return Counts(**{name: value + theirs[name] for name, value in vars(self).items()})

    @property
    def precision(self) -> float | None:
        return self.true_alerts / self.alerts if self.alerts else None

    @property
    def recall(self) -> float | None:
        return self.found_scenarios / self.scenarios if self.scenarios else None

    @property
    def f1(self) -> float | None:
        p, r = self.precision, self.recall
        if p is None or r is None:
            return None
        return 2 * p * r / (p + r) if p + r else 0.0

    @property
    def false_positive_rate(self) -> float | None:
        if not self.benign_windows:
            return None
        return self.flagged_benign_windows / self.benign_windows


def _evidence_ids(detection: SpoofingDetection) -> set:
    return {e.event_id for e in (*detection.order_events, *detection.opposite_executions)}


def _window(account_id: str, instrument_id: str, at: datetime) -> tuple[str, str, int]:
    return account_id, instrument_id, int(at.timestamp()) // WINDOW_SECONDS


def score_run(
    events: Iterable[Event],
    labels: Sequence[ScenarioLabel],
    detections: Sequence[SpoofingDetection],
) -> Counts:
    """Compare one run's detections with its labels.

    A detection is true if a spoofing label for the same account and instrument shares an event
    with its evidence. A window is one account, instrument and minute in which the account entered
    an order; it is benign unless a label for that account and instrument overlaps it.
    """
    spoofing = [label for label in labels if label.category == RULE_ID]

    def matches(detection: SpoofingDetection, label: ScenarioLabel) -> bool:
        return (
            detection.account_id in label.account_ids
            and detection.instrument_id == label.instrument_id
            and not _evidence_ids(detection).isdisjoint(label.event_ids)
        )

    true = [d for d in detections if any(matches(d, label) for label in spoofing)]
    false = [d for d in detections if d not in true]
    found = sum(any(matches(d, label) for d in detections) for label in spoofing)

    active = {
        _window(e.account_id, e.instrument_id, e.event_ts)
        for e in events
        if isinstance(e, OrderNew)
    }
    labelled = set()
    for label in spoofing:
        first = int(label.start_ts.timestamp()) // WINDOW_SECONDS
        last = int(label.end_ts.timestamp()) // WINDOW_SECONDS
        for account_id in label.account_ids:
            labelled.update((account_id, label.instrument_id, n) for n in range(first, last + 1))
    benign = active - labelled
    flagged = {_window(d.account_id, d.instrument_id, d.large_since) for d in false} & benign

    return Counts(
        alerts=len(detections),
        true_alerts=len(true),
        scenarios=len(spoofing),
        found_scenarios=found,
        benign_windows=len(benign),
        flagged_benign_windows=len(flagged),
    )


def evaluate(
    seeds: Iterable[int],
    duration_seconds: float,
    scenarios: int,
    config: SpoofingConfig | None = None,
) -> tuple[Counts, int]:
    """Totals over one generated run per seed, and how many scenarios could not be injected."""
    total, skipped = Counts(), 0
    for seed in seeds:
        run = generate_events(
            FlowConfig(seed=seed, duration_seconds=duration_seconds, spoofing_scenarios=scenarios)
        )
        detector = SpoofingDetector(config)
        for event in run.events:
            detector.add(event)
        total += score_run(run.events, run.labels, detector.evaluate())
        skipped += run.skipped_scenarios
    return total, skipped


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sentineltrade.detection.evaluate")
    parser.add_argument("--first-seed", type=int, default=FIRST_SEED)
    parser.add_argument("--seeds", type=int, default=SEED_COUNT, help="number of runs")
    parser.add_argument("--duration", type=float, default=900.0, help="seconds per run")
    parser.add_argument("--scenarios", type=int, default=4, help="spoofing scenarios per run")
    args = parser.parse_args(argv)

    seeds = range(args.first_seed, args.first_seed + args.seeds)
    counts, skipped = evaluate(seeds, args.duration, args.scenarios)
    result = vars(counts) | {
        "skipped_scenarios": skipped,
        "precision": counts.precision,
        "recall": counts.recall,
        "f1": counts.f1,
        "false_positive_rate": counts.false_positive_rate,
    }
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
