# Databricks notebook source
# 01 — Generate synthetic orders with deliberately injected faults
#
# Purpose: create the Bronze input for the framework. The data is synthetic
# and generated, with known faults injected on purpose, so the first run of
# the rule engine is a built-in test: the scorecard must catch them.
#
# Faults injected (deterministic, seed 42):
#   - duplicate order_id values (5 rows reuse an earlier order_id)
#   - null customer_id (10 rows)
#   - negative quantity (8 rows)
#   - total_amount not equal to quantity * unit_price (10 rows)
#   - order_date 10 days old (5 rows, stale against a 48-hour freshness SLO)
#   - mid-stream schema change: discount_code appears only from row 500 on
#
# Output: main.dq_framework.bronze_orders, main.dq_framework.ref_customers
# The notebooks were syntax-checked only; they have not been run on Databricks.

import random
from datetime import datetime, timedelta
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DecimalType, TimestampType,
)

CATALOG = "main"
SCHEMA = "dq_framework"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_orders"
REF_TABLE = f"{CATALOG}.{SCHEMA}.ref_customers"

SEED = 42
NUM_ORDERS = 1000
NUM_CUSTOMERS = 200
PRODUCTS = [f"P-{100 + i}" for i in range(1, 21)]
REGIONS = ["NORTH", "SOUTH", "EAST", "WEST"]
STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]

spark = SparkSession.builder.getOrCreate()

rng = random.Random(SEED)
now = datetime.now().replace(microsecond=0)

# --- Reference customers ---------------------------------------------------
ref_customers = [
    {
        "customer_id": f"CUST-{i:04d}",
        "customer_name": f"Customer {i}",
        "region": rng.choice(REGIONS),
    }
    for i in range(1, NUM_CUSTOMERS + 1)
]
ref_df = spark.createDataFrame(
    ref_customers,
    StructType([
        StructField("customer_id", StringType(), False),
        StructField("customer_name", StringType(), True),
        StructField("region", StringType(), True),
    ]),
)
ref_df.write.format("delta").mode("overwrite").saveAsTable(REF_TABLE)
print(f"Wrote {ref_df.count()} rows to {REF_TABLE}")

# --- Base orders (clean) ----------------------------------------------------
orders = []
for i in range(1, NUM_ORDERS + 1):
    quantity = rng.randint(1, 5)
    unit_price = Decimal(str(round(rng.uniform(10.0, 250.0), 2)))
    orders.append({
        "order_id": f"ORD-{i:06d}",
        "customer_id": f"CUST-{rng.randint(1, NUM_CUSTOMERS):04d}",
        "order_date": now - timedelta(hours=rng.randint(1, 47)),
        "product_id": rng.choice(PRODUCTS),
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": Decimal(quantity) * unit_price,
        "status": rng.choice(STATUSES),
        "region": rng.choice(REGIONS),
        # Schema evolution: discount_code appears only from row 500 on.
        "discount_code": "SAVE10" if i >= 500 and rng.random() < 0.3 else None,
        "ingest_ts": now,
        "source_file": "orders_2026-06-01.json",
    })

# --- Inject faults (deterministic) ------------------------------------------
# 1. Duplicate order_id: 5 rows reuse an earlier order_id.
for src_idx in (10, 50, 100, 200, 300):
    dup = dict(orders[src_idx])
    dup["order_date"] = now - timedelta(hours=rng.randint(1, 47))
    orders.append(dup)

# 2. Null customer_id: 10 rows.
for idx in rng.sample(range(NUM_ORDERS), 10):
    orders[idx]["customer_id"] = None

# 3. Negative quantity: 8 rows.
for idx in rng.sample(range(NUM_ORDERS), 8):
    orders[idx]["quantity"] = -rng.randint(1, 3)
    orders[idx]["total_amount"] = Decimal(orders[idx]["quantity"]) * orders[idx]["unit_price"]

# 4. Amount mismatch: 10 rows where total != quantity * unit_price.
for idx in rng.sample(range(NUM_ORDERS), 10):
    orders[idx]["total_amount"] = orders[idx]["total_amount"] + Decimal("7.50")

# 5. Stale order_date: 5 rows 10 days old (breaches the 48-hour freshness SLO).
for idx in rng.sample(range(NUM_ORDERS), 5):
    orders[idx]["order_date"] = now - timedelta(days=10)

order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_date", TimestampType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(10, 2), True),
    StructField("total_amount", DecimalType(10, 2), True),
    StructField("status", StringType(), True),
    StructField("region", StringType(), True),
    StructField("discount_code", StringType(), True),
    StructField("ingest_ts", TimestampType(), True),
    StructField("source_file", StringType(), True),
])

bronze_df = spark.createDataFrame(orders, order_schema)
bronze_df.write.format("delta").mode("overwrite").saveAsTable(BRONZE_TABLE)
print(f"Wrote {bronze_df.count()} rows to {BRONZE_TABLE}")
print("Faults injected: 5 duplicate order_id, 10 null customer_id, "
      "8 negative quantity, 10 amount mismatches, 5 stale order_date, "
      "discount_code from row 500 on.")
