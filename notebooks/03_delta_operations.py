# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Delta Lake operations
# MAGIC Run after the core Bronze/Silver/Gold notebooks. These operations target only the practice schema.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "de_associate_lab"
target = f"{CATALOG}.{SCHEMA}.delta_merge_practice"
source = f"{CATALOG}.{SCHEMA}.delta_merge_source"

spark.sql(f"""
CREATE OR REPLACE TABLE {target} (
  claim_id STRING,
  claim_status STRING,
  claim_amount DECIMAL(12,2)
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {target} VALUES
  ('C500', 'OPEN', 1000.00),
  ('C501', 'OPEN', 2500.00)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {source} (
  claim_id STRING,
  claim_status STRING,
  claim_amount DECIMAL(12,2)
) USING DELTA
""")

spark.sql(f"""
INSERT INTO {source} VALUES
  ('C501', 'PAID', 2500.00),
  ('C502', 'OPEN', 700.00)
""")

# COMMAND ----------

# MERGE performs upsert: update matching key, insert new key.
spark.sql(f"""
MERGE INTO {target} AS t
USING {source} AS s
ON t.claim_id = s.claim_id
WHEN MATCHED THEN UPDATE SET
  t.claim_status = s.claim_status,
  t.claim_amount = s.claim_amount
WHEN NOT MATCHED THEN INSERT (claim_id, claim_status, claim_amount)
VALUES (s.claim_id, s.claim_status, s.claim_amount)
""")

display(spark.table(target).orderBy("claim_id"))

# COMMAND ----------

# Inspect transaction history and query an earlier version.
display(spark.sql(f"DESCRIBE HISTORY {target}"))

# If the table has at least two versions, replace 0 with an available historical version:
# display(spark.sql(f"SELECT * FROM {target} VERSION AS OF 0"))

# COMMAND ----------

# Update/delete are DML; use only on this disposable practice table.
spark.sql(f"UPDATE {target} SET claim_status = 'UNDER_REVIEW' WHERE claim_id = 'C500'")
spark.sql(f"DELETE FROM {target} WHERE claim_id = 'C502'")
display(spark.table(target).orderBy("claim_id"))

# COMMAND ----------

# Optional maintenance. Safe on a disposable lab table; do not change VACUUM retention defaults.
# spark.sql(f"OPTIMIZE {target}")
# spark.sql(f"VACUUM {target}")
