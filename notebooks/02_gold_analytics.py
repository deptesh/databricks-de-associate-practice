# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Gold analytics and performance inspection
# MAGIC Run after `01_silver_transform.py`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "de_associate_lab"
silver_claims = spark.table(f"{CATALOG}.{SCHEMA}.silver_claims")
silver_policies = spark.table(f"{CATALOG}.{SCHEMA}.silver_policies")

# Monthly business metrics by product / region.
claims_by_month = (silver_claims
    .withColumn("claim_month", F.date_format("claim_date", "yyyy-MM"))
    .groupBy("claim_month", "product", "region")
    .agg(
        F.count("claim_id").alias("claim_rows"),
        F.countDistinct("claim_id").alias("unique_claims"),
        F.countDistinct("policy_id").alias("unique_policies_with_claims"),
        F.sum("claim_amount").alias("total_claim_amount"),
        F.avg("claim_amount").alias("average_claim_amount"),
        F.approx_count_distinct("customer_id").alias("approx_customers"),
    ))

# Policy premium is aggregated separately to avoid multiplying premium by claim count.
premium_by_segment = (silver_policies
    .filter(F.col("policy_status") == "ACTIVE")
    .groupBy("product", "region")
    .agg(
        F.countDistinct("policy_id").alias("active_policies"),
        F.sum("annual_premium").alias("annual_premium_total"),
    ))

claims_by_segment = (silver_claims
    .groupBy("product", "region")
    .agg(
        F.countDistinct("claim_id").alias("claim_count"),
        F.sum("claim_amount").alias("incurred_claim_amount"),
    ))

gold_loss_metrics = (premium_by_segment
    .join(claims_by_segment, ["product", "region"], "left")
    .fillna({"claim_count": 0, "incurred_claim_amount": 0})
    .withColumn(
        "claim_to_annual_premium_ratio",
        F.when(F.col("annual_premium_total") > 0,
               F.col("incurred_claim_amount") / F.col("annual_premium_total"))
         .otherwise(F.lit(None))
    ))

# COMMAND ----------

claims_by_month.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_claims_by_month")
gold_loss_metrics.write.mode("overwrite").format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_loss_metrics_by_region_product")

display(spark.table(f"{CATALOG}.{SCHEMA}.gold_claims_by_month").orderBy("claim_month", "region", "product"))
display(spark.table(f"{CATALOG}.{SCHEMA}.gold_loss_metrics_by_region_product").orderBy("region", "product"))

# COMMAND ----------

# Compare join plans. Broadcast is beneficial only if the dimension side is small enough.
large_side = silver_claims.alias("c")
small_side = silver_policies.select("policy_id", "product", "region").alias("p")

regular_join = large_side.join(small_side, "policy_id", "left")
broadcast_join = large_side.join(F.broadcast(small_side), "policy_id", "left")

print("Regular join plan:")
regular_join.explain("formatted")
print("Broadcast join plan:")
broadcast_join.explain("formatted")

# COMMAND ----------

# Mini exercises: uncomment and compare results.
# display(silver_claims.groupBy("region").count())
# display(silver_claims.groupBy("region").agg(F.count("claim_id"), F.countDistinct("claim_id")))
# display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_claim_events")
#         .select("claim_id", F.explode_outer("event_types").alias("event_type")))
