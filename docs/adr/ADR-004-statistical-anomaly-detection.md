# ADR-004 — Statistical anomaly detection with a z-score rule

## Context

Per-row rule checks catch invalid rows, but they cannot catch a run where every row is valid and the volume is wrong — a feed that delivers half its usual rows, or a mean order value that doubles overnight. That failure is visible only by comparing a run against its own history.

## Decision

Track three metrics per run in `dq_run_metrics` (row count, null rate of `customer_id`, mean `total_amount`) and compare each against its rolling history with a z-score: `z = (current - mean) / stddev`. A finding is written to `dq_anomalies` when `|z| > 3`, i.e. more than 3 standard deviations from the rolling mean. Fewer than 5 previous runs records `INSUFFICIENT_HISTORY` and no verdict.

## Alternatives considered

- **Fixed thresholds (e.g. "row count must not drop sharply")** — easy to explain, but a fixed cut-off is wrong for tables whose volume legitimately varies by day of week or season.
- **A machine-learning anomaly model** — can learn seasonality, but it is a model to train, tune, and explain, and its verdicts are hard to audit for a framework whose whole point is transparent, checkable quality.

## Consequences

- The rule is explicit and auditable: anyone can recompute the z-score from `dq_run_metrics`.
- The threshold (3 standard deviations) is a stated design choice, not a measured result; it can be tuned per metric if real history shows it is too noisy or too quiet.
- History is required before the check means anything, so early runs deliberately record `INSUFFICIENT_HISTORY` instead of faking a verdict.
- A genuine business change (a sale, a promotion) will fire an anomaly; triage in the runbook distinguishes a real change from a data fault.
