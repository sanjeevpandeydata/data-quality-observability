# Databricks notebook source
# 06 — Scorecard and alerts: human-readable run summary + alert payload
#
# Purpose: build the run summary from dq_scorecard and dq_anomalies and
# emit a structured alert payload. The payload is a JSON log line only —
# this notebook does not send email or call any messaging service. Wiring
# the payload to an alerting channel is a deployment decision.
#
# Input: main.dq_framework.dq_scorecard, dq_anomalies, dq_quarantine
# The notebooks were syntax-checked only; they have not been run on Databricks.

import json
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CATALOG = "main"
SCHEMA = "dq_framework"
SCORECARD_TABLE = f"{CATALOG}.{SCHEMA}.dq_scorecard"
ANOMALIES_TABLE = f"{CATALOG}.{SCHEMA}.dq_anomalies"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.dq_quarantine"

spark = SparkSession.builder.getOrCreate()

latest = (
    spark.table(SCORECARD_TABLE)
    .agg(F.max("checked_at").alias("latest_run"))
    .collect()[0]["latest_run"]
)
scorecard = spark.table(SCORECARD_TABLE).filter(F.col("checked_at") == F.lit(latest))
run_id = scorecard.select("run_id").limit(1).collect()[0]["run_id"]

counts = {
    row["status"]: row["count"]
    for row in scorecard.groupBy("status").count().collect()
}
passed = counts.get("PASS", 0)
failed = counts.get("FAIL", 0)
warned = counts.get("WARN", 0)

worst = (
    scorecard.filter(F.col("status").isin("FAIL", "WARN"))
    .orderBy(F.col("failure_rate").desc())
    .select("rule_name", "severity", "status", "rows_checked",
            "rows_failed", "failure_rate")
    .limit(5)
    .collect()
)

anomalies = (
    spark.table(ANOMALIES_TABLE)
    .filter((F.col("run_id") == run_id) & (F.col("status") == "ANOMALY"))
    .select("metric", "current_value", "mean_value", "z_score")
    .collect()
)

quarantined = (
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("run_id") == run_id)
    .count()
)

verdict = "FAIL" if failed > 0 else ("WARN" if warned > 0 else "PASS")

print("=" * 60)
print(f"DATA QUALITY RUN SUMMARY — run {run_id}")
print(f"Checked at: {latest}")
print(f"Verdict: {verdict}")
print(f"Rules: {passed} PASS, {failed} FAIL, {warned} WARN")
print(f"Rows quarantined this run: {quarantined}")
if worst:
    print("Worst failing rules:")
    for row in worst:
        print(f"  - {row['rule_name']} [{row['severity']}/{row['status']}]: "
              f"{row['rows_failed']}/{row['rows_checked']} failed "
              f"(rate {row['failure_rate']})")
if anomalies:
    print("Anomalies:")
    for row in anomalies:
        print(f"  - {row['metric']}: current {row['current_value']}, "
              f"mean {row['mean_value']}, z={row['z_score']}")
else:
    print("Anomalies: none")
print("=" * 60)

alert_payload = {
    "alert_type": "dq_run_summary",
    "run_id": run_id,
    "checked_at": str(latest),
    "verdict": verdict,
    "rules_passed": passed,
    "rules_failed": failed,
    "rules_warned": warned,
    "rows_quarantined": quarantined,
    "worst_rules": [
        {"rule_name": r["rule_name"], "severity": r["severity"],
         "status": r["status"], "failure_rate": r["failure_rate"]}
        for r in worst
    ],
    "anomalies": [
        {"metric": r["metric"], "current_value": r["current_value"],
         "z_score": r["z_score"]}
        for r in anomalies
    ],
    "generated_at": datetime.now().isoformat(),
}
print("ALERT PAYLOAD (structured log only, not sent anywhere):")
print(json.dumps(alert_payload, indent=2))
