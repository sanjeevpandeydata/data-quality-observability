# Data Dictionary

All tables live in catalog `main`, schema `dq_framework`, unless stated otherwise.

## Domain tables

### `bronze_orders`

Raw orders exactly as received, plus ingestion metadata. Append-only.

| Column | Type | Description |
|---|---|---|
| `order_id` | string | Business key for the order. Must be unique; duplicates are a fault. |
| `customer_id` | string | Customer who placed the order. Must exist in `ref_customers`. |
| `order_date` | timestamp | When the order was placed. Used by the freshness rule. |
| `product_id` | string | Product ordered. |
| `quantity` | int | Units ordered. Must be >= 1; negative values are a fault. |
| `unit_price` | decimal(10,2) | Price per unit. Must be > 0. |
| `total_amount` | decimal(10,2) | Must equal `quantity * unit_price`; a mismatch is a fault. |
| `status` | string | One of `PLACED`, `SHIPPED`, `DELIVERED`, `CANCELLED`. |
| `region` | string | One of `NORTH`, `SOUTH`, `EAST`, `WEST`. |
| `discount_code` | string | Nullable. Appears mid-stream as a schema-evolution example; absent (null) in earlier events. |
| `ingest_ts` | timestamp | When the row was ingested into Bronze. |
| `source_file` | string | File the row came from. |

### `silver_orders`

Orders that passed the quality gate. Same columns as `bronze_orders`, excluding rows held in `dq_quarantine` for the run. Written only when the gate passes.

### `gold_daily_sales`

Daily sales aggregates by date and region.

| Column | Type | Description |
|---|---|---|
| `order_date` | date | Day of the orders. |
| `region` | string | Region. |
| `orders_count` | long | Number of orders that day in that region. |
| `total_revenue` | decimal(12,2) | Sum of `total_amount`. |
| `avg_order_value` | decimal(10,2) | Mean `total_amount`. |

### `ref_customers`

Reference customer list used by the REFERENTIAL rule. Generated with the data in notebook 01; in a real deployment this would be a governed dimension table.

| Column | Type | Description |
|---|---|---|
| `customer_id` | string | Customer key. |
| `customer_name` | string | Customer name. |
| `region` | string | Customer region. |

## Framework tables

### `dq_rules`

Rule definitions loaded from `config/rules.json`. Upserted by `rule_name`.

| Column | Type | Description |
|---|---|---|
| `rule_name` | string | Unique rule name, e.g. `orders_order_id_unique`. |
| `table_name` | string | Table the rule runs against. |
| `rule_type` | string | One of `NOT_NULL`, `UNIQUE`, `RANGE`, `ALLOWED_VALUES`, `REFERENTIAL`, `FRESHNESS`, `SCHEMA`, `ROW_COUNT_MIN`, `EXPRESSION`. |
| `column_name` | string | Column the rule checks (null for table-level rules such as `ROW_COUNT_MIN`). |
| `parameters` | string | JSON parameters for the rule type (see below). |
| `severity` | string | `BLOCKING` or `WARNING`. |
| `is_active` | boolean | Inactive rules are loaded but not run. |
| `created_at` | timestamp | When the definition was loaded. |

### `dq_scorecard`

One row per rule per run.

| Column | Type | Description |
|---|---|---|
| `run_id` | string | Run identifier, shared by every row of one run. |
| `table_name` | string | Table checked. |
| `rule_name` | string | Rule that ran. |
| `rule_type` | string | Rule type. |
| `severity` | string | `BLOCKING` or `WARNING`. |
| `status` | string | `PASS` (no failing rows), `FAIL` (failing rows, BLOCKING), `WARN` (failing rows, WARNING). |
| `rows_checked` | long | Rows the rule evaluated. |
| `rows_failed` | long | Rows that failed the rule. |
| `failure_rate` | double | `rows_failed / rows_checked`, 0 when `rows_checked` is 0. |
| `checked_at` | timestamp | When the rule ran. |

### `dq_quarantine`

Failed rows, held for review. Append-only.

| Column | Type | Description |
|---|---|---|
| `run_id` | string | Run that quarantined the row. |
| `table_name` | string | Source table. |
| `rule_name` | string | Rule that caught the row. |
| `quarantine_reason` | string | Human-readable reason, e.g. `NULL customer_id`. |
| `order_id` | string | Order key of the failed row (null when the row itself lacks it). |
| `customer_id` | string | As in the source row. |
| `order_date` | timestamp | As in the source row. |
| `product_id` | string | As in the source row. |
| `quantity` | int | As in the source row. |
| `unit_price` | decimal(10,2) | As in the source row. |
| `total_amount` | decimal(10,2) | As in the source row. |
| `status` | string | As in the source row. |
| `region` | string | As in the source row. |
| `quarantined_at` | timestamp | When the row was quarantined. |

### `dq_contracts`

Contract validation results, one row per contract version per run.

| Column | Type | Description |
|---|---|---|
| `contract_version` | string | Contract version, e.g. `v1`, `v2`. |
| `table_name` | string | Table validated. |
| `effective_from` | date | Date the contract version took effect. |
| `expected_columns` | string | JSON list of expected columns (name, type, required). |
| `freshness_slo_hours` | int | Freshness SLO in hours. |
| `row_count_min` | long | Minimum row count. |
| `status` | string | `PASS` or `FAIL`. |
| `failure_detail` | string | What mismatched, null on PASS. |
| `validated_at` | timestamp | When the validation ran. |

### `dq_anomalies`

Drift findings from the z-score check.

| Column | Type | Description |
|---|---|---|
| `run_id` | string | Run that produced the finding. |
| `table_name` | string | Table the metric was measured on. |
| `metric` | string | `row_count`, `null_rate_customer_id`, or `mean_total_amount`. |
| `current_value` | double | Value measured this run. |
| `mean_value` | double | Rolling mean of the metric over previous runs. Null when history is insufficient. |
| `stddev_value` | double | Rolling standard deviation. Null when history is insufficient. |
| `z_score` | double | `(current - mean) / stddev`. Null when history is insufficient. |
| `threshold_stddevs` | double | 3.0 — the stated z-score threshold. |
| `status` | string | `ANOMALY` (if \|z\| > 3), `NORMAL`, or `INSUFFICIENT_HISTORY`. |
| `checked_at` | timestamp | When the check ran. |

### `dq_run_metrics`

Per-run metrics kept as rolling history for anomaly detection. One row per metric per run.

| Column | Type | Description |
|---|---|---|
| `run_id` | string | Run identifier. |
| `table_name` | string | Table measured. |
| `metric` | string | `row_count`, `null_rate_customer_id`, or `mean_total_amount`. |
| `metric_value` | double | Measured value. |
| `measured_at` | timestamp | When the metric was measured. |

## Rule-config schema (`config/rules.json`)

An array of rule objects. Each object:

| Field | Type | Required | Description |
|---|---|---|---|
| `rule_name` | string | yes | Unique name, e.g. `orders_quantity_positive`. |
| `table_name` | string | yes | Table the rule runs against. |
| `rule_type` | string | yes | One of the nine rule types in `dq_rules`. |
| `column` | string | no | Column checked; null for table-level rules (`ROW_COUNT_MIN`, `SCHEMA`, `FRESHNESS` uses the timestamp column). |
| `parameters` | object | yes | Type-specific parameters (see the architecture doc). |
| `severity` | string | yes | `BLOCKING` or `WARNING`. |
| `is_active` | boolean | no | Default true. |

## Contract-config schema (`config/contracts/orders_v<version>.json`)

| Field | Type | Required | Description |
|---|---|---|---|
| `contract_version` | string | yes | `v1`, `v2`, … |
| `table_name` | string | yes | Table the contract covers. |
| `effective_from` | string (date) | yes | Date the version took effect. |
| `expected_columns` | array | yes | Each entry: `name`, `type`, `required` (boolean). |
| `freshness_slo_hours` | integer | yes | Freshness SLO in hours. |
| `row_count_min` | integer | yes | Minimum row count. |
