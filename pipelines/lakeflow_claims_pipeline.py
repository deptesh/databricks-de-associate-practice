# Lakeflow Spark Declarative Pipelines source — configure this file as pipeline code.
# Do NOT run this file as a regular notebook. Set the pipeline target catalog/schema
# in the pipeline configuration and create the Volume path referenced below.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/<catalog>/<schema>/<volume>/incoming/claims"


@dp.table(name="bronze_claims")
def bronze_claims():
    """Incrementally ingest source JSON files; pipeline manages flow state."""
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(SOURCE_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


@dp.table(name="silver_claims")
@dp.expect_or_drop("claim_id_required", "claim_id IS NOT NULL")
@dp.expect_or_drop("policy_id_required", "policy_id IS NOT NULL")
@dp.expect_or_drop("non_negative_claim_amount", "CAST(claim_amount AS DECIMAL(12,2)) >= 0")
def silver_claims():
    """Standardize common fields and keep rows meeting core quality rules."""
    return (
        spark.readStream.table("bronze_claims")
        .withColumn("claim_id", F.upper(F.trim(F.col("claim_id"))))
        .withColumn("policy_id", F.upper(F.trim(F.col("policy_id"))))
        .withColumn("claim_amount", F.col("claim_amount").cast("decimal(12,2)"))
        .withColumn("claim_date", F.to_date("claim_date"))
        .withColumn("claim_status", F.upper(F.trim(F.col("claim_status"))))
    )


@dp.materialized_view(name="gold_claims_by_status")
def gold_claims_by_status():
    """Business aggregate for reporting and downstream analytics."""
    return (
        spark.read.table("silver_claims")
        .groupBy("claim_status")
        .agg(
            F.countDistinct("claim_id").alias("unique_claims"),
            F.sum("claim_amount").alias("total_claim_amount"),
            F.avg("claim_amount").alias("average_claim_amount"),
        )
    )
