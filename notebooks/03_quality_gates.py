# Databricks notebook source
# 03 — Quality gate: promote Bronze to Silver only if no BLOCKING rule failed
#
# Purpose: read the latest run from dq_scorecard and decide whether
# bronze_orders may be promoted to silver_orders.
#
# Gate semantics (fail-closed):
#   - Any BLOCKING rule with status FAIL  -> raise, promotion is blocked.
#   - Only WARNING rules with status WARN -> log the warnings, promote.
#   - Every rule PASS                    -> promote.
# Promotion excludes rows held in dq_quarantine for this run; quarantined
# rows are never silently dropped, they are held for review.
#
# Output: main.dq_framework.silver_orders
# The notebooks were syntax-checked only; they have not been run on Databricks.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CATALOG = "main"
SCHEMA = "dq_framework"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_orders"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_orders"
SCORECARD_TABLE = f"{CATALOG}.{SCHEMA}.dq_scorecard"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.dq_quarantine"

spark = SparkSession.builder.getOrCreate()

# Latest run: the most recent checked_at in the scorecard.
latest = (
    spark.table(SCORECARD_TABLE)
    .agg(F.max("checked_at").alias("latest_run"))
    .collect()[0]["latest_run"]
)
scorecard = spark.table(SCORECARD_TABLE).filter(F.col("checked_at") == F.lit(latest))
run_id = scorecard.select("run_id").limit(1).collect()[0]["run_id"]
print(f"Gate check for run {run_id} (checked at {latest})")

blocking_failures = scorecard.filter(
    (F.col("severity") == "BLOCKING") & (F.col("status") == "FAIL")
).collect()
warnings = scorecard.filter(F.col("status") == "WARN").collect()

for w in warnings:
    print(f"WARNING: rule {w['rule_name']} is WARN "
          f"({w['rows_failed']}/{w['rows_checked']} failed, "
          f"rate {w['failure_rate']}) — recorded, promotion continues.")

if blocking_failures:
    failed_names = ", ".join(r["rule_name"] for r in blocking_failures)
    raise Exception(
        f"QUALITY GATE FAILED for run {run_id}: BLOCKING rules failed: "
        f"{failed_names}. Silver promotion is blocked. "
        f"Review dq_quarantine for run {run_id} and fix the source or the "
        f"rule, then re-run notebooks 02-03."
    )

print("Quality gate PASSED: no BLOCKING rule failed.")

# Promote Bronze to Silver, excluding rows quarantined in this run.
quarantined_ids = (
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("run_id") == run_id)
    .select("order_id")
    .distinct()
)
bronze = spark.table(BRONZE_TABLE)
silver = bronze.join(quarantined_ids, on="order_id", how="left_anti")
silver.write.format("delta").mode("overwrite").saveAsTable(SILVER_TABLE)
print(f"Promoted {silver.count()} rows to {SILVER_TABLE} "
      f"(excluded {bronze.count() - silver.count()} quarantined rows)")

# --- Quarantine review -------------------------------------------------------
print("Quarantine review for this run (failed rows by rule):")
(
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("run_id") == run_id)
    .groupBy("rule_name", "quarantine_reason")
    .count()
    .orderBy(F.col("count").desc())
    .show(truncate=False)
)
