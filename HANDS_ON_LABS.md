# Hands-on Route (about 4–6 focused hours)

The core lab uses synthetic insurance policy/claim records. No external data, cloud storage account, or paid cluster is needed if your workspace provides Spark compute and Unity Catalog table creation.

## Lab 1 — Bronze ingestion

Run `notebooks/00_bronze_seed.py`.

You should see three Delta tables:
- `bronze_policies`
- `bronze_claims`
- `bronze_claim_events`

Inspect schema and rows. Identify the duplicate claim ID, null amount, negative amount, and inconsistent input formatting. Explain why Bronze retains raw values rather than immediately deleting bad records.

## Lab 2 — Silver quality and standardization

Run `notebooks/01_silver_transform.py`.

Expected outputs:
- `silver_policies`
- `silver_claims`
- rejected-row counts printed by the notebook

Checks:
- one row per `claim_id` after keeping the latest `updated_at` record;
- invalid/null/negative amounts are excluded from the curated table and counted in the rejected set;
- dates and decimal values are typed;
- policy attributes are available through a join.

## Lab 3 — Gold analytics and performance

Run `notebooks/02_gold_analytics.py`.

Expected outputs:
- `gold_claims_by_month`
- `gold_loss_metrics_by_region_product`

Experiment:
- compare inner and left joins;
- compare `count(*)`, `count(claim_id)`, and `countDistinct(claim_id)`;
- call `explain("formatted")` before/after a broadcast join;
- inspect the Spark UI for shuffle stages.

## Lab 4 — Delta operations

Run `notebooks/03_delta_operations.py` and review `sql/exam_sql_patterns.sql`.

Practice `MERGE`, `DESCRIBE HISTORY`, time travel, `UPDATE`, and `DELETE` on the lab tables. Never test `VACUUM` with a zero-hour retention override on important data.

## Lab 5 — Auto Loader (optional)

Create a Unity Catalog Volume, upload JSON files, then edit and run `notebooks/04_autoloader_template.py`.

Try adding a new JSON field and observe schema evolution. Note that with `addNewColumns`, a stream may stop on schema change and need a restart. Observe the schema state and checkpoint directories.

## Lab 6 — Lakeflow pipeline (optional)

Create a Lakeflow Spark Declarative Pipeline, set its target catalog/schema, configure a Unity Catalog Volume path in `pipelines/lakeflow_claims_pipeline.py`, and add that Python file as pipeline source. This is configured/run as a pipeline, not as a normal notebook.

## Lab 7 — Jobs and CI/CD (UI / CLI)

Create a Lakeflow Job with Bronze → Silver → Gold task dependencies. Add a retry to a task and inspect run history/DAG. Compare scheduled, file-arrival, and table-update triggers.

For CI/CD, inspect the root-level `databricks.yml`. Configure the workspace host and cluster ID, run `databricks bundle validate`, then deploy only to a personal development workspace after reviewing the planned resources.

## Lab 8 — Unity Catalog governance (concept + optional permissions)

Read the SQL examples in `sql/exam_sql_patterns.sql`. In a safe personal lab schema, practice `SHOW GRANTS`, `GRANT`, and `REVOKE`. Learn how row filters, column masks, ABAC governed tags, Delta Sharing, and Lakehouse Federation differ. You may need administrator privileges for policy configuration.
