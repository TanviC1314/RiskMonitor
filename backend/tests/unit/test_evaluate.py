"""The metric definitions, checked on a case small enough to count by hand."""

from sentineltrade.common.events import OrderNew
from sentineltrade.detection.evaluate import Counts, evaluate, score_run
from sentineltrade.generator.labels import ScenarioCategory, ScenarioLabel
from tests.unit.test_spoofing import detect, history, pattern


def label(events, scenario_id="SCN-1"):
    return ScenarioLabel(
        scenario_id=scenario_id,
        category=ScenarioCategory.SPOOFING,
        account_ids=("ACC-1",),
        instrument_id="INS-1",
        start_ts=min(e.event_ts for e in events),
        end_ts=max(e.event_ts for e in events),
        order_ids=tuple(e.order_id for e in events if isinstance(e, OrderNew)),
        event_ids=tuple(e.event_id for e in events),
        description="test",
    )


def test_counts_true_false_and_missed():
    injected = pattern(at=60)
    unlabelled = pattern(at=150)  # the same behaviour with no label is a false positive
    missed = pattern(at=240, opposite=False)  # labelled, but the rule does not fire
    events = history() + injected + unlabelled + missed

    counts = score_run(events, [label(injected), label(missed, "SCN-2")], detect(events))

    assert (counts.alerts, counts.true_alerts) == (2, 1)
    assert (counts.scenarios, counts.found_scenarios) == (2, 1)
    assert counts.precision == counts.recall == counts.f1 == 0.5
    # benign: the history account's minute and the unlabelled minute
    assert (counts.benign_windows, counts.flagged_benign_windows) == (2, 1)
    assert counts.false_positive_rate == 0.5


def test_metrics_are_absent_rather_than_invented_when_undefined():
    empty = Counts()
    assert (empty.precision, empty.recall, empty.f1, empty.false_positive_rate) == (None,) * 4


def test_evaluation_is_repeatable():
    first = evaluate(range(3000, 3002), duration_seconds=240, scenarios=2)
    assert first == evaluate(range(3000, 3002), duration_seconds=240, scenarios=2)
    assert first[0].scenarios + first[1] == 4
