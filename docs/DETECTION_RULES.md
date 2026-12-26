# Detection rules and methodology

Status: **the spoofing rule is implemented; the others are design.** Thresholds below are
illustrative starting values for synthetic data. They are not regulatory limits or industry standards.

Every output is an **indicator for investigation**, never a finding of misconduct. Legitimate
activity, such as market making, can resemble these patterns.

## Rules

| Rule | Signals (all configurable, with per-instrument overrides) | Starting values |
| --- | --- | --- |
| Spoofing | Order size at least k times the median recent order size; cancelled within T; little of it filled; same account executes on the opposite side nearby | k=5, T=10 s, filled <= 10%, window 30 s |
| Layering | At least N same-side orders at distinct prices within W; most cancelled; opposite-side execution | N=4, W=60 s, cancelled >= 80% |
| Wash trading | Matches where both sides are the same or related accounts; repeated round trips with little net position change | 3 matches in 10 min |
| Unusual volume | Robust z-score (median and MAD) against the same time-of-day baseline | z >= 4 |
| Cancellation ratio | Cancelled-to-submitted ratio over a window, with a minimum sample size | ratio >= 0.9, at least 20 orders |
| Pre-announcement | Account activity before an announcement that departs from its own baseline | lookback 2 h |

Price movement around a spoofing or layering candidate is recorded as supporting evidence. It
does not show that the orders caused the movement.

A rule needing a baseline does not fire until a minimum history exists.

## Spoofing rule, exactly

An order raises a detection when all of these hold:

1. It is a limit order whose quantity, at entry or after a modification, is at least
   `size_multiple` (5) times the median size of other new orders on the instrument in the previous
   `baseline_window_seconds` (300). With fewer than `min_baseline_orders` (20) it is not judged.
2. It was cancelled no more than `cancel_within_seconds` (10) after it became that large.
3. No more than `max_filled_fraction` (10%) of it was filled.
4. The same account executed on the opposite side of the same instrument between the order's
   entry and `opposite_window_seconds` (30) after its cancellation.

Thresholds are inclusive and can be overridden per instrument. All times are event times. The
detector accepts events in any order and judges an order once its window has closed, so an alert
arrives at least 30 seconds of event time after the cancellation.

One account spreading the pattern across related accounts is not detected by this rule.

## How the generator simulates spoofing

Three repeated cycles per scenario: a large limit order (8 to 15 times the instrument's average
size) is placed one tick inside the best price, a smaller market order is sent on the opposite
side and trades, and the large order is cancelled 1.5 to 5.5 seconds after it was placed. The
orders go through the same matching engine as normal flow, so they can be partly filled.

Not modelled yet: any price effect of the large order, and scenarios where the pattern is
hidden among other activity. Detectors tested only on this pattern prove little about harder
cases.

## Risk score

Each alert has a score from 0 to 100 built from named, configurable components, for example
size anomaly, cancellation speed, opposite-side activity, repetition and (later) model anomaly
score. The breakdown is stored with the alert and shown to the analyst. Severity bands (Low,
Medium, High) are configurable.

The score **ranks review priority**. It is not a probability of criminal activity.

For spoofing (maximum points, then what earns them in full):

| Component | Max | Full points when |
| --- | --- | --- |
| Size | 30 | the order is twice the size threshold |
| Speed | 20 | cancelled immediately, falling to none at the time limit |
| Opposite activity | 20 | the opposite-side quantity reaches the median order size |
| Unfilled | 10 | nothing was filled |
| Repetition | 20 | two or more earlier occurrences by the account on the instrument |

Severity is Low below 50, Medium from 50 and High from 70. These bands are untuned defaults.

## Machine learning

- Isolation Forest over features per account, instrument and window, kept separate from rules.
- Trained on data generated with a different seed from the evaluation data.
- Labels are never used as features.

## Evaluation definitions

Defined before measuring, so results cannot be shaped afterwards.

| Metric | Definition |
| --- | --- |
| True positive | Alert whose category matches a labelled scenario and whose evidence overlaps its events |
| Precision | Alerts that are true positives / all alerts |
| Recall | Labelled scenarios with at least one matching alert / all labelled scenarios |
| F1 | Harmonic mean of precision and recall |
| False-positive rate | Benign account-instrument-windows that raised an alert / all benign ones |
| Coverage | Recall reported separately per scenario category |
| Latency | Time from ingestion to alert persisted, reported as p50 and p95 |

No results are reported yet. Results on synthetic data say nothing about real-market
performance, because the same project defines both the patterns and the detectors.
