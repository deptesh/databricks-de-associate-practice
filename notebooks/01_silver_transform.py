# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Silver cleaning, deduplication, and conformance
# MAGIC Run after `00_bronze_seed.py`.

# COMMAND ----------

from pyspark.sql import functions as F, Window

CATALOG = "workspace"  # Keep consistent with 00_bronze_seed.py.
SCHEMA = "de_associate_lab"
claims_table = f"{CATALOG}.{SCHEMA}.bronze_claims"
policies_table = f"{CATALOG}.{SCHEMA}.bronze_policies"

raw_claims = spark.table(claims_table)
raw_policies = spark.table(policies_table)

# Standardize types and strings. Keep the original Bronze data unchanged.
standardized = (raw_claims
    .withColumn("claim_id", F.upper(F.trim(F.col("claim_id"))))
    .withColumn("policy_id", F.upper(F.trim(F.col("policy_id"))))
    .withColumn("claim_status", F.upper(F.trim(F.col("claim_status"))))
    .withColumn("claim_amount", F.col("claim_amount_raw").cast("decimal(12,2)"))
    .withColumn("claim_date", F.to_date("claim_date_raw", "yyyy-MM-dd"))
    .withColumn("updated_at", F.to_timestamp("updated_at_raw", "yyyy-MM-dd HH:mm:ss"))
)

# Apply deterministic latest-record-wins deduplication.
latest_window = Window.partitionBy("claim_id").orderBy(
    F.col("updated_at").desc_nulls_last(),
    F.col("source_system").asc_nulls_last()
)
latest_claims = (standardized
    .filter(F.col("claim_id").isNotNull())
    .withColumn("_rn", F.row_number().over(latest_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn"))

# Quality criteria: keys, valid amount, non-negative amount, parseable date, known policy key.
valid_condition = (
    F.col("policy_id").isNotNull()
    & F.col("claim_amount").isNotNull()
    & (F.col("claim_amount") >= F.lit(0))
    & F.col("claim_date").isNotNull()
)
valid_claims = latest_claims.filter(valid_condition)
rejected_claims = latest_claims.filter(~valid_condition)

print(f"Bronze input rows: {raw_claims.count()}")
print(f"Rows after latest-record deduplication: {latest_claims.count()}")
print(f"Valid Silver claim rows: {valid_claims.count()}")
print(f"Rejected rows after deduplication: {rejected_claims.count()}")

# COMMAND ----------

clean_policies = (raw_policies
    .withColumn("policy_id", F.upper(F.trim("policy_id")))
    .withColumn("customer_id", F.upper(F.trim("customer_id")))
    .withColumn("product", F.initcap(F.trim("product")))
    .withColumn("region", F.upper(F.trim("region")))
    .withColumn("policy_status", F.upper(F.trim("policy_status")))
    .filter(F.col("policy_id").isNotNull())
    .dropDuplicates(["policy_id"]))

# Add policy attributes. Left join retains valid claims even if the policy lookup is missing.
silver_claims = (valid_claims.alias("c")
    .join(F.broadcast(clean_policies).alias("p"), on="policy_id", how="left")
    .select(
        F.col("c.claim_id"), F.col("c.policy_id"), F.col("p.customer_id"),
        F.col("p.product"), F.col("p.region"), F.col("c.claim_amount"),
        F.col("c.claim_status"), F.col("c.claim_date"), F.col("c.updated_at"),
        F.col("c.source_system"), F.col("p.policy_status")
    ))

# Persist curated datasets as managed Delta tables.
clean_policies.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.silver_policies")
silver_claims.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.silver_claims")
rejected_claims.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.silver_rejected_claims")

# COMMAND ----------

# Assertions act as lightweight test checks for the lab.
assert spark.table(f"{CATALOG}.{SCHEMA}.silver_claims").count() == valid_claims.count()
assert (spark.table(f"{CATALOG}.{SCHEMA}.silver_claims")
        .groupBy("claim_id").count().filter("count > 1").count() == 0)
assert spark.table(f"{CATALOG}.{SCHEMA}.silver_rejected_claims").count() > 0

display(spark.table(f"{CATALOG}.{SCHEMA}.silver_claims").orderBy("claim_date", "claim_id"))
