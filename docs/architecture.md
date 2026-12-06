# Architecture — Data Quality & Observability Framework

## Purpose

A reusable framework that proves the data in a Medallion lakehouse is trustworthy. It is not a set of one-off checks pasted into a pipeline: rules, contracts, gates, quarantine, and drift detection are first-class components with their own tables, and every run leaves an auditable trail.

## Components

### 1. Rule engine (`notebooks/02_rule_engine.py`)

Rules are data, not code. `config/rules.json` declares each rule with `rule_name`, `table_name`, `rule_type`, `column`, `parameters`, and `severity` (`BLOCKING` or `WARNING`). The engine:

1. Loads the rule definitions into `dq_rules` (upsert by `rule_name`, so re-running the notebook never duplicates a definition).
2. For each active rule, builds the failing-rows query for its `rule_type` and runs it against the declared table with PySpark.
3. Writes one row per rule per run to `dq_scorecard`: `run_id`, `table_name`, `rule_name`, `rule_type`, `severity`, `status` (`PASS` / `FAIL` / `WARN`), `rows_checked`, `rows_failed`, `failure_rate`, `checked_at`.
4. Writes every failing row to `dq_quarantine` with `rule_name` and `quarantine_reason`.

Rule types and their failing-rows definition:

| Rule type | A row fails when | Parameters |
|---|---|---|
| `NOT_NULL` | the column is null | — |
| `UNIQUE` | the column value appears more than once | — |
| `RANGE` | the column is outside the range | `min`, `max` (either may be omitted) |
| `ALLOWED_VALUES` | the column value is not in the list | `allowed_values` |
| `REFERENTIAL` | the column value is absent from the reference table | `reference_table`, `reference_column` |
| `FRESHNESS` | the newest timestamp in the column is older than the limit | `max_age_hours` |
| `SCHEMA` | the table is missing a column or a type differs | `expected_columns` (name + type) |
| `ROW_COUNT_MIN` | the table has fewer rows than the minimum | `min_rows` |
| `EXPRESSION` | the SQL expression is false for the row | `expression` |

Status semantics: a rule with zero failing rows is `PASS`. A rule with failing rows and severity `BLOCKING` is `FAIL`. A rule with failing rows and severity `WARNING` is `WARN` — recorded, but it does not block promotion.

### 2. Quality gates (`notebooks/03_quality_gates.py`)

Promotion from Bronze to Silver is gated on the latest `dq_scorecard` for that run:

- If any `BLOCKING` rule has status `FAIL`, the gate raises an exception and promotion does not happen. The run is loud, never silent.
- If only `WARNING` rules have status `WARN`, the gate logs the warnings and promotion continues.
- If every rule passed, the gate passes and Silver is written from Bronze, excluding rows present in `dq_quarantine` for this run.

The gate reads the scorecard, not the raw data, so the promotion decision is always traceable to a recorded check. The notebook also includes a quarantine-review query (failed rows by rule) so an operator can inspect what was held back before re-running.

### 3. Data contracts (`notebooks/04_contracts.py`)

Each table has a versioned contract in `config/contracts/<table>_v<version>.json`:

```json
{
  "contract_version": "v2",
  "table_name": "bronze_orders",
  "effective_from": "2026-06-01",
  "expected_columns": [{"name": "order_id", "type": "string", "required": true}],
  "freshness_slo_hours": 48,
  "row_count_min": 500
}
```

The contract check validates the live table against its contract version:

- **Schema:** every expected column exists with the expected type. A missing column or a type change is a mismatch.
- **Freshness:** the newest `order_date` must be within `freshness_slo_hours`. Older than that is a breach of the SLO.
- **Row count:** the table must hold at least `row_count_min` rows.

Each validation writes one row to `dq_contracts` with `contract_version`, `table_name`, `effective_from`, `freshness_slo_hours`, `row_count_min`, `validated_at`, and `status` (`PASS` / `FAIL`). A mismatch raises, so a broken contract is never silently accepted. When the source evolves — for example, the new `discount_code` column appears — the contract moves to `v2` with an `effective_from` date, and the old version stays on record. Contracts are versioned, never overwritten.

### 4. Anomaly detection (`notebooks/05_anomaly_detection.py`)

Three metrics are tracked per run in `dq_run_metrics`: row count of `silver_orders`, null rate of `customer_id`, and mean `total_amount`. On each run the notebook:

1. Computes the current value of each metric.
2. Reads the rolling history of that metric from previous runs (at least 5 runs required; with fewer, it records `INSUFFICIENT_HISTORY` and skips the verdict).
3. Computes the mean and standard deviation of the history and the z-score: `z = (current - mean) / stddev`.
4. Flags a finding in `dq_anomalies` when `|z| > 3` — more than 3 standard deviations from the rolling mean. The finding records `metric`, `current_value`, `mean_value`, `stddev_value`, `z_score`, `threshold_stddevs` (3.0), and `status` (`ANOMALY` / `NORMAL` / `INSUFFICIENT_HISTORY`).

The rule is stated explicitly and uses only the rolling history — no ML library, no hidden threshold. A sudden drop in row count or a jump in mean order value is caught even when every individual row passes its rule checks, because the checks are per-row and the anomaly check is per-run.

### 5. Scorecard and alerts (`notebooks/06_scorecard_and_alerts.py`)

Builds a human-readable run summary from `dq_scorecard` and `dq_anomalies`: counts of PASS / FAIL / WARN rules, the worst failing rules by failure rate, quarantine totals, and any anomalies. It also emits a structured alert payload (a JSON log line) with the run verdict. It does not send email or call any messaging service — wiring the payload to an alerting channel is a deployment decision, not a framework behaviour.

### 6. Quarantine design

`dq_quarantine` is append-only. A quarantined row is never deleted from Bronze and never silently dropped from Silver — it is held back from promotion with its `rule_name` and `quarantine_reason`, and the operator reviews it (see `docs/runbook.md`). Re-running the pipeline after a fix re-evaluates the same rows; a row that now passes is promoted, and the old quarantine rows remain as audit history.

## Data flow

```
source orders (with faults)
  -> bronze_orders
  -> rule engine (config/rules.json) -> dq_scorecard + dq_quarantine
  -> quality gate -> silver_orders (blocked on BLOCKING FAIL)
  -> gold_daily_sales
  -> contracts check (config/contracts/) -> dq_contracts
  -> anomaly detection (rolling history) -> dq_anomalies + dq_run_metrics
  -> scorecard & alerts (summary + alert payload)
```

## Failure modes

| Failure | What happens | How to recover |
|---|---|---|
| A BLOCKING rule fails | Gate raises; Silver is not promoted; Bronze and the scorecard are untouched | Fix the source or the rule, review quarantine, re-run notebooks 02–03 |
| A WARNING rule fails | Gate logs the warning and promotion continues; the WARN status is on the scorecard | Triage per the runbook; fix the source if the warning is real |
| Contract schema mismatch | Contract check raises; the mismatch is recorded in `dq_contracts` | Publish a new contract version with an `effective_from` date, or fix the source schema |
| Freshness SLO breach | Contract check fails on freshness | Check the source feed; backfill if the feed resumes |
| Anomaly fires | Finding written to `dq_anomalies`; the run is not blocked | Triage per the runbook; a real business change (e.g. a sale) is closed as expected, a data fault is fixed at source |
| Rule config is invalid JSON | Rule engine fails at load, before any check runs | Fix `config/rules.json` and re-run; nothing was written |
| Less than 5 runs of history | Anomaly check records `INSUFFICIENT_HISTORY` and skips | Run the pipeline a few more times; no verdict is faked from thin history |

## Testing approach

- Notebooks are syntax-checked only; they have not been run on Databricks. Before quoting any result, run them on a cluster and record the outcome in `results/scorecard_template.md`.
- The generated data carries known faults (see the README), so a first run is a built-in test: the scorecard must show FAIL on the duplicate, null, negative-quantity, amount-mismatch, and freshness rules, and the gate must block promotion.
- The sample files under `data/` show the expected shapes: `sample_orders.csv` (30 rows, faults included) and `sample_scorecard.csv` (10 scorecard rows matching `config/rules.json`).
- The rule engine is written so a rule can be tested in isolation: one entry in `config/rules.json`, one run of notebook 02.

## Limits

- Synthetic, generated sample data with deliberately injected faults; no production data and no production result claimed.
- Notebooks syntax-checked only, not run on Databricks.
- The alert step emits a structured log payload only; no real email or messaging call.
- Anomaly detection needs at least 5 previous runs before a z-score verdict is meaningful.
- The REFERENTIAL rule checks against a reference customer list generated with the data; in a real deployment that list would be a governed dimension table.
