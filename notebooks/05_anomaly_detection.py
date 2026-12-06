# Databricks notebook source
# 05 — Anomaly detection: z-score drift vs rolling history
#
# Purpose: compare this run's metrics against the rolling history of
# previous runs and flag drift. The rule is stated explicitly:
#   z = (current - mean) / stddev, flag ANOMALY when |z| > 3
# (more than 3 standard deviations from the rolling mean).
#
# Metrics tracked per run in dq_run_metrics:
#   - row_count: rows in silver_orders
#   - null_rate_customer_id: share of silver_orders rows with null customer_id
#   - mean_total_amount: mean total_amount in silver_orders
#
# At least 5 previous runs are required. With fewer, the check records
# INSUFFICIENT_HISTORY and skips the verdict — no verdict is faked from
# thin history. No ML library is used.
#
# Output: main.dq_framework.dq_run_metrics, dq_anomalies
# The notebooks were syntax-checked only; they have not been run on Databricks.

import math
import uuid
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType,
)

CATALOG = "main"
SCHEMA = "dq_framework"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_orders"
METRICS_TABLE = f"{CATALOG}.{SCHEMA}.dq_run_metrics"
ANOMALIES_TABLE = f"{CATALOG}.{SCHEMA}.dq_anomalies"

MIN_HISTORY_RUNS = 5
THRESHOLD_STDDEVS = 3.0

spark = SparkSession.builder.getOrCreate()
run_id = str(uuid.uuid4())
checked_at = datetime.now().replace(microsecond=0)

# --- Current metrics ---------------------------------------------------------
silver = spark.table(SILVER_TABLE)
agg = silver.agg(
    F.count("*").alias("row_count"),
    F.mean(F.when(F.col("customer_id").isNull(), 1).otherwise(0)).alias("null_rate"),
    F.mean("total_amount").alias("mean_amount"),
).collect()[0]
current = {
    "row_count": float(agg["row_count"]),
    "null_rate_customer_id": float(agg["null_rate"] or 0.0),
    "mean_total_amount": float(agg["mean_amount"] or 0.0),
}
print(f"Run {run_id} metrics: {current}")

# --- Persist current metrics (history for future runs) -----------------------
metric_rows = [
    (run_id, "silver_orders", name, value, checked_at)
    for name, value in current.items()
]
metrics_df = spark.createDataFrame(
    metric_rows,
    StructType([
        StructField("run_id", StringType(), False),
        StructField("table_name", StringType(), True),
        StructField("metric", StringType(), True),
        StructField("metric_value", DoubleType(), True),
        StructField("measured_at", TimestampType(), True),
    ]),
)
metrics_df.write.format("delta").mode("append").saveAsTable(METRICS_TABLE)

# --- Z-score vs rolling history ----------------------------------------------
history = spark.table(METRICS_TABLE).filter(F.col("run_id") != run_id)
anomaly_rows = []
for metric, value in current.items():
    past = (
        history.filter(F.col("metric") == metric)
        .select("metric_value")
        .collect()
    )
    values = [r["metric_value"] for r in past]
    if len(values) < MIN_HISTORY_RUNS:
        anomaly_rows.append((
            run_id, "silver_orders", metric, value, None, None, None,
            THRESHOLD_STDDEVS, "INSUFFICIENT_HISTORY", checked_at,
        ))
        print(f"{metric}: INSUFFICIENT_HISTORY "
              f"({len(values)} previous runs, need {MIN_HISTORY_RUNS})")
        continue
    mean = sum(values) / len(values)
    stddev = math.sqrt(sum((v - mean) ** 2 for v in values) / len(values))
    if stddev == 0:
        z_score, status = 0.0, "NORMAL"
    else:
        z_score = (value - mean) / stddev
        status = "ANOMALY" if abs(z_score) > THRESHOLD_STDDEVS else "NORMAL"
    anomaly_rows.append((
        run_id, "silver_orders", metric, value, mean, stddev,
        round(z_score, 4), THRESHOLD_STDDEVS, status, checked_at,
    ))
    print(f"{metric}: current={value}, mean={mean:.4f}, stddev={stddev:.4f}, "
          f"z={z_score:.2f} -> {status}")

anomalies_df = spark.createDataFrame(
    anomaly_rows,
    StructType([
        StructField("run_id", StringType(), False),
        StructField("table_name", StringType(), True),
        StructField("metric", StringType(), True),
        StructField("current_value", DoubleType(), True),
        StructField("mean_value", DoubleType(), True),
        StructField("stddev_value", DoubleType(), True),
        StructField("z_score", DoubleType(), True),
        StructField("threshold_stddevs", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("checked_at", TimestampType(), True),
    ]),
)
anomalies_df.write.format("delta").mode("append").saveAsTable(ANOMALIES_TABLE)
print(f"Wrote {len(anomaly_rows)} anomaly rows to {ANOMALIES_TABLE}")
