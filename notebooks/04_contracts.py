# Databricks notebook source
# 04 — Data contracts: validate live tables against versioned contracts
#
# Purpose: load every contract in config/contracts/, compare the live table
# against its contract version (schema, freshness SLO, row-count minimum),
# and write one row per contract version per run to dq_contracts.
#
# A mismatch raises: a broken contract is never silently accepted. When the
# source evolves, publish a new contract version with a new effective_from
# date; never edit an old version in place.
#
# Output: main.dq_framework.dq_contracts
# The notebooks were syntax-checked only; they have not been run on Databricks.

import json
import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    IntegerType, DateType, TimestampType,
)

CATALOG = "main"
SCHEMA = "dq_framework"
CONTRACTS_TABLE = f"{CATALOG}.{SCHEMA}.dq_contracts"

# Directory holding config/contracts/orders_v<version>.json as uploaded
# to the workspace / volume. Point this at your copy before running.
CONTRACTS_DIR = "config/contracts"

spark = SparkSession.builder.getOrCreate()
validated_at = datetime.now().replace(microsecond=0)


def load_contracts(directory):
    contracts = []
    for name in sorted(os.listdir(directory)):
        if not name.endswith(".json"):
            continue
        with open(os.path.join(directory, name), "r") as f:
            contract = json.load(f)
        for field in ("contract_version", "table_name", "effective_from",
                      "expected_columns", "freshness_slo_hours", "row_count_min"):
            if field not in contract:
                raise ValueError(f"Contract {name} is missing field: {field}")
        contracts.append(contract)
    if not contracts:
        raise ValueError(f"No contract files found in {directory}")
    return contracts


def validate(contract):
    """Validate one contract against its live table. Returns (status, detail)."""
    table = spark.table(f"{CATALOG}.{SCHEMA}.{contract['table_name']}")
    failures = []

    # Schema: every expected column exists with the expected type.
    live = {f.name: f.dataType.simpleString() for f in table.schema.fields}
    for col in contract["expected_columns"]:
        if col["name"] not in live:
            failures.append(f"missing column {col['name']}")
        elif live[col["name"]] != col["type"]:
            failures.append(
                f"column {col['name']} type is {live[col['name']]}, "
                f"expected {col['type']}"
            )
        elif col.get("required") and table.filter(F.col(col["name"]).isNull()).count() > 0:
            failures.append(f"required column {col['name']} contains nulls")

    # Freshness: newest order_date within the SLO.
    max_date = table.agg(F.max("order_date").alias("max_date")).collect()[0]["max_date"]
    if max_date is None:
        failures.append("table is empty, freshness cannot be checked")
    else:
        age_hours = (datetime.now() - max_date).total_seconds() / 3600
        if age_hours > contract["freshness_slo_hours"]:
            failures.append(
                f"freshness breach: newest order_date is {age_hours:.1f} hours old, "
                f"SLO is {contract['freshness_slo_hours']} hours"
            )

    # Row count minimum.
    row_count = table.count()
    if row_count < contract["row_count_min"]:
        failures.append(
            f"row count {row_count} is below minimum {contract['row_count_min']}"
        )

    if failures:
        return "FAIL", "; ".join(failures)
    return "PASS", None


def main():
    contracts = load_contracts(CONTRACTS_DIR)
    print(f"Loaded {len(contracts)} contracts from {CONTRACTS_DIR}")

    rows = []
    failed = []
    for contract in contracts:
        status, detail = validate(contract)
        print(f"{contract['table_name']} {contract['contract_version']}: {status}"
              + (f" — {detail}" if detail else ""))
        rows.append((
            contract["contract_version"],
            contract["table_name"],
            datetime.strptime(contract["effective_from"], "%Y-%m-%d").date(),
            json.dumps(contract["expected_columns"]),
            contract["freshness_slo_hours"],
            contract["row_count_min"],
            status,
            detail,
            validated_at,
        ))
        if status == "FAIL":
            failed.append(contract["contract_version"])

    results_df = spark.createDataFrame(
        rows,
        StructType([
            StructField("contract_version", StringType(), False),
            StructField("table_name", StringType(), True),
            StructField("effective_from", DateType(), True),
            StructField("expected_columns", StringType(), True),
            StructField("freshness_slo_hours", IntegerType(), True),
            StructField("row_count_min", LongType(), True),
            StructField("status", StringType(), True),
            StructField("failure_detail", StringType(), True),
            StructField("validated_at", TimestampType(), True),
        ]),
    )
    results_df.write.format("delta").mode("append").saveAsTable(CONTRACTS_TABLE)
    print(f"Wrote {len(rows)} contract results to {CONTRACTS_TABLE}")

    if failed:
        raise Exception(
            f"CONTRACT CHECK FAILED for versions: {', '.join(failed)}. "
            f"See dq_contracts failure_detail. Publish a new contract version "
            f"or fix the source, then re-run this notebook."
        )


main()
