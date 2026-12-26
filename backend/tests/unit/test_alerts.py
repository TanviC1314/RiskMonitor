from dataclasses import replace
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from sentineltrade.detection.alerts import ScoringConfig, Severity, build_alert
from tests.unit.test_spoofing import detect, history, pattern

NOW = datetime(2026, 1, 15, 10, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def detection():
    (found,) = detect(history() + pattern())
    return found


def test_the_score_is_the_sum_of_its_explained_components(detection):
    alert = build_alert(detection, NOW)
    points = {c.name: c.points for c in alert.score_breakdown}
    assert points == {
        "size": 30.0,  # ten times the median is the maximum for a threshold of five
        "speed": 14.0,  # 3 s of the 10 s allowed
        "opposite_activity": 16.0,  # 80 against a median of 100
        "unfilled": 10.0,
        "repetition": 0.0,
    }
    assert alert.risk_score == 70.0
    assert all(c.explanation and 0 <= c.points <= c.maximum for c in alert.score_breakdown)


@pytest.mark.parametrize(
    ("changes", "severity"),
    [
        ({"quantity": 500, "opposite_quantity": 1}, Severity.LOW),
        ({"opposite_quantity": 20}, Severity.MEDIUM),
        ({"prior_cycles": 2}, Severity.HIGH),
    ],
)
def test_severity_bands(detection, changes, severity):
    assert build_alert(replace(detection, **changes), NOW).severity is severity


def test_the_alert_carries_its_evidence(detection):
    alert = build_alert(detection, NOW)
    assert alert.category == "SPOOFING"
    assert [e.role for e in alert.evidence] == ["ORDER", "OPPOSITE_EXECUTION", "ORDER"]
    assert alert.transaction_ids == tuple(e.trade_id for e in detection.opposite_executions)
    assert alert.triggered_rules[0].parameters["size_multiple"] == 5
    assert alert.event_from < alert.event_to
    for text in (detection.account_id, detection.instrument_id, "does not establish"):
        assert text in alert.explanation


def test_the_same_order_always_gives_the_same_alert_id(detection):
    first = build_alert(detection, NOW)
    again = build_alert(detection, NOW.replace(hour=23))
    assert (first.alert_id, first.dedup_key) == (again.alert_id, again.dedup_key)


@pytest.mark.parametrize("config", [{"size": 31}, {"medium_from": 80}])
def test_inconsistent_scoring_configuration_is_refused(config):
    with pytest.raises(ValidationError):
        ScoringConfig(**config)
