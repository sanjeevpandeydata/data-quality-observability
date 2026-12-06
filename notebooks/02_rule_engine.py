# Databricks notebook source
# 02 — Rule engine: run every rule in config/rules.json
#
# Purpose: load the rule definitions, evaluate each one against its table
# with PySpark, write one scorecard row per rule per run to dq_scorecard,
# and write every failing row to dq_quarantine.
#
# Rules are config, not code: adding a rule is an entry in config/rules.json.
# A rule with failing rows and severity BLOCKING is FAIL; with severity
# WARNING it is WARN. A rule with no failing rows is PASS.
#
# Output: main.dq_framework.dq_rules, dq_scorecard, dq_quarantine
# The notebooks were syntax-checked only; they have not been run on Databricks.

import json
import uuid
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, BooleanType, TimestampType,
)

CATALOG = "main"
SCHEMA = "dq_framework"
RULES_TABLE = f"{CATALOG}.{SCHEMA}.dq_rules"
SCORECARD_TABLE = f"{CATALOG}.{SCHEMA}.dq_scorecard"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.dq_quarantine"

# Path to config/rules.json as uploaded to the workspace / volume.
# Point this at your copy of the file before running.
RULES_PATH = "config/rules.json"

spark = SparkSession.builder.getOrCreate()
run_id = str(uuid.uuid4())
checked_at = datetime.now().replace(microsecond=0)


def load_rules(path):
    """Load and validate the rule config. Fails fast on bad config."""
    with open(path, "r") as f:
        rules = json.load(f)
    required = {"rule_name", "table_name", "rule_type", "severity"}
    for rule in rules:
        missing = required - set(rule.keys())
        if missing:
            raise ValueError(f"Rule {rule.get('rule_name')} is missing fields: {missing}")
        if rule["rule_type"] not in {
            "NOT_NULL", "UNIQUE", "RANGE", "ALLOWED_VALUES",
            "REFERENTIAL", "FRESHNESS", "SCHEMA", "ROW_COUNT_MIN", "EXPRESSION",
        }:
            raise ValueError(f"Rule {rule['rule_name']}: unknown rule_type {rule['rule_type']}")
        if rule["severity"] not in {"BLOCKING", "WARNING"}:
            raise ValueError(f"Rule {rule['rule_name']}: unknown severity {rule['severity']}")
    return rules


def failing_rows(rule, df, spark):
    """Return (failing_rows_df, rows_checked, rows_failed) for one rule."""
    rtype = rule["rule_type"]
    col = rule.get("column")
    params = rule.get("parameters", {})
    table = rule["table_name"]
    rows_checked = df.count()

    if rtype == "NOT_NULL":
        failed = df.filter(F.col(col).isNull())
    elif rtype == "UNIQUE":
        dup_keys = (
            df.groupBy(col).count().filter(F.col("count") > 1).select(col)
        )
        failed = df.join(dup_keys, on=col, how="inner")
    elif rtype == "RANGE":
        cond = F.lit(False)
        if "min" in params:
            cond = cond | (F.col(col) < params["min"])
        if "max" in params:
            cond = cond | (F.col(col) > params["max"])
        failed = df.filter(cond)
    elif rtype == "ALLOWED_VALUES":
        failed = df.filter(~F.col(col).isin(params["allowed_values"]))
    elif rtype == "REFERENTIAL":
        ref = spark.table(params["reference_table"])
        failed = df.join(
            ref.select(F.col(params["reference_column"]).alias("_ref_key")),
            df[col] == F.col("_ref_key"), how="left_anti",
        )
    elif rtype == "FRESHNESS":
        max_age_hours = params["max_age_hours"]
        cutoff = datetime.now() - timedelta(hours=max_age_hours)
        failed = df.filter(F.col(col) < F.lit(cutoff))
    elif rtype == "SCHEMA":
        live = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        mismatched = [
            c for c in params["expected_columns"]
            if live.get(c["name"]) != c["type"]
        ]
        if mismatched:
            # Schema failure applies to the whole table: every row fails.
            return df, rows_checked, rows_checked
        return df.limit(0), rows_checked, 0
    elif rtype == "ROW_COUNT_MIN":
        shortfall = max(0, params["min_rows"] - rows_checked)
        return df.limit(0), rows_checked, shortfall
    elif rtype == "EXPRESSION":
        failed = df.filter(f"NOT ({params['expression']})")
    else:  # pragma: no cover - load_rules already rejects unknown types
        raise ValueError(f"Unknown rule_type: {rtype}")

    return failed, rows_checked, failed.count()


def main():
    rules = load_rules(RULES_PATH)
    print(f"Loaded {len(rules)} rules from {RULES_PATH} (run {run_id})")

    # Upsert rule definitions into dq_rules so the config is auditable.
    rules_rows = [(
        r["rule_name"], r["table_name"], r["rule_type"],
        r.get("column"), json.dumps(r.get("parameters", {})),
        r["severity"], r.get("is_active", True), checked_at,
    ) for r in rules]
    rules_df = spark.createDataFrame(
        rules_rows,
        StructType([
            StructField("rule_name", StringType(), False),
            StructField("table_name", StringType(), True),
            StructField("rule_type", StringType(), True),
            StructField("column_name", StringType(), True),
            StructField("parameters", StringType(), True),
            StructField("severity", StringType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("created_at", TimestampType(), True),
        ]),
    )
    rules_df.write.format("delta").mode("overwrite").saveAsTable(RULES_TABLE)

    scorecard_rows = []
    for rule in rules:
        if not rule.get("is_active", True):
            continue
        df = spark.table(f"{CATALOG}.{SCHEMA}.{rule['table_name']}")
        failed_df, rows_checked, rows_failed = failing_rows(rule, df, spark)
        if rows_failed == 0:
            status = "PASS"
        elif rule["severity"] == "BLOCKING":
            status = "FAIL"
        else:
            status = "WARN"
        failure_rate = (rows_failed / rows_checked) if rows_checked else 0.0
        scorecard_rows.append((
            run_id, rule["table_name"], rule["rule_name"], rule["rule_type"],
            rule["severity"], status, rows_checked, rows_failed,
            round(failure_rate, 6), checked_at,
        ))
        print(f"{rule['rule_name']}: {status} "
              f"({rows_failed}/{rows_checked} failed)")

        if rows_failed > 0 and failed_df is not None:
            quarantine = (
                failed_df
                .withColumn("run_id", F.lit(run_id))
                .withColumn("table_name", F.lit(rule["table_name"]))
                .withColumn("rule_name", F.lit(rule["rule_name"]))
                .withColumn("quarantine_reason",
                            F.lit(f"Failed rule {rule['rule_name']}"))
                .withColumn("quarantined_at", F.lit(checked_at))
                .select("run_id", "table_name", "rule_name", "quarantine_reason",
                        "order_id", "customer_id", "order_date", "product_id",
                        "quantity", "unit_price", "total_amount", "status",
                        "region", "quarantined_at")
            )
            quarantine.write.format("delta").mode("append").saveAsTable(QUARANTINE_TABLE)

    scorecard_df = spark.createDataFrame(
        scorecard_rows,
        StructType([
            StructField("run_id", StringType(), False),
            StructField("table_name", StringType(), True),
            StructField("rule_name", StringType(), True),
            StructField("rule_type", StringType(), True),
            StructField("severity", StringType(), True),
            StructField("status", StringType(), True),
            StructField("rows_checked", LongType(), True),
            StructField("rows_failed", LongType(), True),
            StructField("failure_rate", DoubleType(), True),
            StructField("checked_at", TimestampType(), True),
        ]),
    )
    scorecard_df.write.format("delta").mode("append").saveAsTable(SCORECARD_TABLE)
    print(f"Wrote {len(scorecard_rows)} scorecard rows to {SCORECARD_TABLE}")


main()
