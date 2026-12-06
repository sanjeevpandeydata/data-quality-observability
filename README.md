# Data Quality & Observability Framework

A reusable, config-driven data quality framework for Delta Lake on Azure Databricks. It checks every table against declared rules and versioned contracts, blocks bad data from being promoted, quarantines failed rows, and watches for drift — so bad data is caught before it reaches a dashboard, not after.

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=flat-square)](https://delta.io/)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)

## The problem

Pipelines fail quietly. A source sends duplicate order IDs, a null customer ID, a negative quantity, a total that does not match quantity × price, a feed that goes stale for 10 days, or a new column that appears without warning. The pipeline still runs green — and the wrong numbers reach the dashboard, the report, or the model.

This project solves that with a framework, not a one-off check: rules and contracts are declared in config, every run is scored, promotion is gated, failed rows are quarantined for review, and drift is measured against history.

## What it proves

- **Config-driven rules** — a new rule is a JSON entry, not a code change. Twelve rules ship in `config/rules.json`, covering NOT_NULL, UNIQUE, RANGE, ALLOWED_VALUES, REFERENTIAL, FRESHNESS, SCHEMA, ROW_COUNT_MIN, and EXPRESSION checks.
- **Fail-closed quality gates** — a BLOCKING failure stops promotion to Silver; WARNING failures are recorded and the run continues. A bad run is loud, never silent.
- **Quarantine, not silent drops** — every failed row lands in `dq_quarantine` with the rule that caught it, so nothing is lost and everything is reviewable.
- **Versioned data contracts** — each table has a contract (schema, required columns, freshness SLO). A missing column, a type change, or stale data beyond the SLO fails the contract check.
- **Measured drift** — row count, null rate, and mean order value are compared against a rolling history with a z-score rule (more than 3 standard deviations = anomaly). No black box, no unexplained threshold.
- **A scorecard on every run** — one row per rule per run in `dq_scorecard`, so quality over time is a query, not a guess.

## Architecture

```mermaid
flowchart LR
    SRC[Source orders\n+ injected faults] --> BRZ[BRONZE\nbronze_orders]
    BRZ --> ENG[Rule engine\nconfig/rules.json]
    ENG --> SC[dq_scorecard\none row per rule per run]
    ENG --> QUAR[dq_quarantine\nfailed rows]
    SC --> GATE[Quality gate\nBLOCKING vs WARNING]
    GATE --> SIL[SILVER\nsilver_orders]
    SIL --> GOLD[GOLD\ngold_daily_sales]
    CON[Contracts\nconfig/contracts/] --> VAL[Contract check]
    VAL --> CTR[dq_contracts]
    SIL --> ANOM[Anomaly detection\nz-score vs history]
    ANOM --> ANO[dq_anomalies]
    SC --> SUM[Scorecard & alerts]
    ANO --> SUM
```

Medallion flow:

| Layer | Table | Purpose |
|---|---|---|
| Bronze | `bronze_orders` | Raw orders exactly as received, plus ingestion metadata only. Append-only. |
| Silver | `silver_orders` | Orders that passed the quality gate. Only promoted rows land here. |
| Gold | `gold_daily_sales` | Daily sales aggregates by date and region. |
| Framework | `dq_rules` | Rule definitions loaded from `config/rules.json`. |
| Framework | `dq_contracts` | Contract validation results, one row per contract version per run. |
| Framework | `dq_scorecard` | One row per rule per run: status, rows checked, rows failed, failure rate. |
| Framework | `dq_quarantine` | Failed rows, with the rule name and quarantine reason. |
| Framework | `dq_anomalies` | Drift findings with z-scores. |
| Framework | `dq_run_metrics` | Per-run metrics (row count, null rate, mean order value) kept as rolling history for anomaly detection. |

All tables live in catalog `main`, schema `dq_framework`.

## Run order

| Step | Notebook | What it does |
|---|---|---|
| 1 | `notebooks/01_generate_data_with_faults.py` | Generates deterministic synthetic orders (~1,000 rows, seeded) with deliberately injected faults, plus a reference customer list. |
| 2 | `notebooks/02_rule_engine.py` | Loads `config/rules.json`, runs every rule, writes `dq_scorecard` and `dq_quarantine`. |
| 3 | `notebooks/03_quality_gates.py` | Promotion gate for Silver. BLOCKING failure raises and blocks promotion. |
| 4 | `notebooks/04_contracts.py` | Validates live tables against versioned contracts, writes `dq_contracts`. |
| 5 | `notebooks/05_anomaly_detection.py` | Z-score drift checks against rolling history, writes `dq_anomalies`. |
| 6 | `notebooks/06_scorecard_and_alerts.py` | Human-readable run summary and a structured alert payload. |

## How to add a new rule

No code change. Add one entry to `config/rules.json`:

```json
{
  "rule_name": "orders_region_allowed",
  "table_name": "bronze_orders",
  "rule_type": "ALLOWED_VALUES",
  "column": "region",
  "parameters": {"allowed_values": ["NORTH", "SOUTH", "EAST", "WEST"]},
  "severity": "WARNING"
}
```

The rule engine picks it up on the next run. Rule types: `NOT_NULL`, `UNIQUE`, `RANGE`, `ALLOWED_VALUES`, `REFERENTIAL`, `FRESHNESS`, `SCHEMA`, `ROW_COUNT_MIN`, `EXPRESSION`. Severities: `BLOCKING` (fails the gate) or `WARNING` (recorded, run continues).

## Source data

The source domain is orders. Each order carries `order_id`, `customer_id`, `order_date`, `product_id`, `quantity`, `unit_price`, `total_amount`, `status`, `region`. The generated data deliberately contains faults so the framework has something to catch: duplicate `order_id` values, null `customer_id` values, negative `quantity`, `total_amount` values that do not equal `quantity * unit_price`, an `order_date` 10 days old (stale), and a mid-stream schema change — a new column, `discount_code`, appears halfway through the feed.

## Design decisions

- [ADR-001](docs/adr/ADR-001-config-driven-rules.md) — config-driven rules, not hardcoded checks
- [ADR-002](docs/adr/ADR-002-fail-closed-gates.md) — fail-closed gates: a BLOCKING failure stops promotion
- [ADR-003](docs/adr/ADR-003-delta-expectations-vs-external-tool.md) — Delta Lake expectations vs an external quality tool
- [ADR-004](docs/adr/ADR-004-statistical-anomaly-detection.md) — statistical anomaly detection with a z-score rule

See [docs/architecture.md](docs/architecture.md) for the full design, [docs/data_dictionary.md](docs/data_dictionary.md) for every table and column, and [docs/runbook.md](docs/runbook.md) for what to do when a gate fails, a contract breaks, or an anomaly fires.

## Limits

- The data is synthetic, generated sample data with deliberately injected faults. It is not production data.
- The notebooks were syntax-checked only; they have not been run on Databricks. No production result is claimed. Run them on your own cluster and record the outcome in `results/scorecard_template.md`.
- The alert step produces a structured log payload only. It does not send email or call any messaging service.
- The anomaly check needs at least 5 previous runs of history before a z-score is meaningful; with fewer runs it records `INSUFFICIENT_HISTORY` and skips the verdict.
