# Runbook — when quality fails

## How to read a run

1. Open `dq_scorecard` for the latest `run_id`: which rules are `FAIL`, which are `WARN`, and what are the `failure_rate` values.
2. Open `dq_quarantine` for the same `run_id`: which rows were held back, and under which `rule_name`.
3. Open `dq_anomalies` for the same `run_id`: any `ANOMALY` findings, with z-scores.
4. Open `dq_contracts`: any `FAIL` with a `failure_detail`.

## When a gate fails (a BLOCKING rule is FAIL)

Silver was **not** promoted. Do not promote it by hand — that defeats the gate.

1. Find the failing rule in `dq_scorecard` and its rows in `dq_quarantine`.
2. Decide which of the three causes it is:
   - **Source data is wrong** (e.g. duplicate `order_id`, null `customer_id`, negative `quantity`): fix the source feed, then re-run notebooks 01–03. The fixed rows will pass and be promoted; the old quarantine rows stay as audit history.
   - **The rule is wrong** (e.g. a legitimate new `status` value is not in the allowed list): update `config/rules.json`, re-run notebooks 02–03. A rule change is a reviewed config change, not a silent edit.
   - **The reference data is stale** (e.g. a new customer is missing from `ref_customers`): refresh the reference list, then re-run notebooks 02–03.
3. Re-run the gate (notebook 03). It passes only when no BLOCKING rule fails.

## When a WARNING rule fires

The run continued and Silver was promoted. Triage within the same day:

1. Check the `failure_rate` in `dq_scorecard`. A small, stable rate (e.g. a few stale rows) is usually a source delay. A sudden jump is a real problem — treat it like a gate failure.
2. If the warning is real, fix the source. If the warning is noise (e.g. the freshness SLO is too tight for a weekend feed), adjust the rule severity or parameter in `config/rules.json` and record why.

## When a contract breaks

1. Read `failure_detail` in `dq_contracts`: schema mismatch, freshness breach, or row-count breach.
2. **Schema mismatch** (missing column, type change): either the source changed and the contract must move to a new version (create `orders_v3.json` with a new `effective_from` date; never edit `v1`/`v2` in place), or the source is wrong and must be fixed.
3. **Freshness breach**: check whether the source feed is delayed or down. If the feed resumes, backfill and re-run notebook 04. If the SLO itself is unrealistic, change it in a new contract version.
4. **Row-count breach**: check for a partial load at the source before assuming data loss.

## When an anomaly fires

1. Read the finding in `dq_anomalies`: the metric, the current value, the rolling mean, and the z-score.
2. Ask: did something real change? A sale or promotion legitimately moves mean order value and row count. If yes, close the finding as expected (note the reason in your run log) and let the rolling history absorb it.
3. If nothing real changed, treat it as a data fault: check the source feed for a partial load, a duplicated load, or a schema change that the per-row rules did not catch.
4. If the anomaly is a false alarm, do not delete the finding. Tune the threshold per metric (the z-score threshold is a stated design choice, 3 standard deviations) and record why.

## When history is insufficient

`dq_anomalies` shows `INSUFFICIENT_HISTORY`. This is normal for the first runs: the check needs at least 5 previous runs. Run the pipeline a few more times; no verdict is faked from thin history.

## Ownership

- **Data engineering** owns the rules, contracts, gates, and the framework code.
- **Source system owners** own fixing bad data at the source.
- **Consumers (analysts, downstream pipelines)** own reporting when they see wrong numbers — the scorecard is the first place to look, before re-running anything.

## Replay

To replay a run: fix the cause, then re-run notebooks 01–06 in order. Bronze is append-only, so a re-run appends a new `run_id` to the scorecard rather than rewriting history. Never delete rows from `dq_scorecard`, `dq_quarantine`, or `dq_anomalies` to make a run look clean.
