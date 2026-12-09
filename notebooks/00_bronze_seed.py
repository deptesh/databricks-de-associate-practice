# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Seed synthetic Bronze data
# MAGIC Creates repeatable insurance-style data for the certification practice labs.
# MAGIC Change CATALOG if your workspace does not use the `workspace` catalog.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType
)
from decimal import Decimal

CATALOG = "workspace"  # Change to a catalog where you have CREATE SCHEMA / CREATE TABLE.
SCHEMA = "de_associate_lab"

# Avoid using untrusted values in SQL identifiers. Edit these constants directly.
assert CATALOG.replace("_", "").replace("-", "").isalnum(), "Invalid catalog identifier"
assert SCHEMA.replace("_", "").replace("-", "").isalnum(), "Invalid schema identifier"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

policy_schema = StructType([
    StructField("policy_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("product", StringType(), True),
    StructField("region", StringType(), True),
    StructField("annual_premium", DecimalType(12, 2), True),
    StructField("policy_status", StringType(), True),
])

policy_rows = [
    ("P100", "U001", "Motor", "North", Decimal("18000.00"), "ACTIVE"),
    ("P101", "U002", "Health", "North", Decimal("24000.00"), "ACTIVE"),
    ("P102", "U003", "Life", "West", Decimal("36000.00"), "ACTIVE"),
    ("P103", "U004", "Motor", "South", Decimal("15000.00"), "LAPSED"),
    ("P104", "U005", "Health", "West", Decimal("28000.00"), "ACTIVE"),
    ("P105", "U006", "Motor", "East", Decimal("17000.00"), "ACTIVE"),
    ("P106", "U007", "Life", "North", Decimal("42000.00"), "ACTIVE"),
    ("P107", "U008", "Health", "South", Decimal("26000.00"), "ACTIVE"),
]
policies_df = spark.createDataFrame(policy_rows, policy_schema)

claims_schema = StructType([
    StructField("claim_id", StringType(), True),
    StructField("policy_id", StringType(), True),
    StructField("claim_amount_raw", StringType(), True),
    StructField("claim_status", StringType(), True),
    StructField("claim_date_raw", StringType(), True),
    StructField("updated_at_raw", StringType(), True),
    StructField("source_system", StringType(), True),
])

claims_rows = [
    ("C100", "P100", "12500.50", "PAID", "2026-01-05", "2026-01-06 09:00:00", "portal"),
    ("C101", "P101", "8000", "OPEN", "2026-01-08", "2026-01-08 11:15:00", "broker"),
    ("C102", "P102", "45000.75", "PAID", "2026-01-10", "2026-01-11 14:00:00", "portal"),
    ("C103", "P103", "3200", "REJECTED", "2026-01-11", "2026-01-12 10:00:00", "legacy"),
    ("C104", "P104", "15000", "OPEN", "2026-02-01", "2026-02-02 08:30:00", "portal"),
    ("C105", "P105", "2200.25", "PAID", "2026-02-03", "2026-02-03 17:20:00", "broker"),
    ("C106", "P106", "70000", "OPEN", "2026-02-09", "2026-02-10 12:00:00", "portal"),
    ("C107", "P107", "5100", "PAID", "2026-02-12", "2026-02-12 13:10:00", "legacy"),
    # Duplicate business key: newer record should win in Silver.
    ("C101", "P101", "8500", "PAID", "2026-01-08", "2026-01-09 07:00:00", "broker"),
    # Deliberately poor-quality rows for rejection / data-quality practice.
    ("C108", "P100", None, "OPEN", "2026-02-13", "2026-02-13 08:00:00", "portal"),
    ("C109", "P105", "-450", "OPEN", "2026-02-15", "2026-02-15 08:00:00", "portal"),
    ("C110", None, "900", "OPEN", "not-a-date", "2026-02-16 08:00:00", "legacy"),
]
claims_df = spark.createDataFrame(claims_rows, claims_schema)

# Nested events are useful for explode / array exercises.
events_schema = StructType([
    StructField("claim_id", StringType(), True),
    StructField("event_types", StringType(), True),
])
events_rows = [
    ("C100", '["SUBMITTED", "ASSESSED", "PAID"]'),
    ("C101", '["SUBMITTED", "ASSESSED"]'),
    ("C102", '["SUBMITTED", "PAID"]'),
    ("C104", '["SUBMITTED"]'),
]
events_df = spark.createDataFrame(events_rows, events_schema).withColumn(
    "event_types", F.from_json("event_types", "array<string>")
)

# COMMAND ----------

policies_df.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_policies")
claims_df.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_claims")
events_df.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_claim_events")

print("Bronze tables created:")
for table_name in ["bronze_policies", "bronze_claims", "bronze_claim_events"]:
    full_name = f"{CATALOG}.{SCHEMA}.{table_name}"
    print(full_name, spark.table(full_name).count())

# COMMAND ----------

# Quick inspection: notice duplicate C101 and deliberately invalid rows.
display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_claims").orderBy("claim_id", "updated_at_raw"))
