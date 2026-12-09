# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Auto Loader template (optional)
# MAGIC Requires a Unity Catalog Volume, JSON files, and permissions to create a streaming table.
# MAGIC Create a volume such as `workspace.de_associate_lab.landing` and upload JSON files to `incoming/claims/`.
# MAGIC Update the three paths and target catalog/schema before running.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "de_associate_lab"
VOLUME = "landing"  # Create this volume in Unity Catalog before running.

SOURCE_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/incoming/claims"
SCHEMA_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/state/claims_schema"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/state/claims_checkpoint"
TARGET_TABLE = f"{CATALOG}.{SCHEMA}.bronze_claims_from_files"

# COMMAND ----------

# Auto Loader incrementally discovers new JSON files.
claims_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(SOURCE_PATH))

query = (claims_stream.writeStream
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE))

query.awaitTermination()

# COMMAND ----------

# Review the target table after the stream completes.
display(spark.table(TARGET_TABLE))

# Lab: add an extra field to a new JSON file and run again. Observe schema evolution.
# For addNewColumns, a schema change can fail the stream once; restart it after the schema update.
