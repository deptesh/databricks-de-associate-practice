# Databricks Data Engineer Associate — High-Yield Cheat Sheet

**Scope:** current exam guide effective 4 May 2026. This is a revision sheet, not an official exam reference or an allowed exam aid.

## 1. Exam map

| Domain | Weight | What to be able to do |
|---|---:|---|
| Databricks Intelligence Platform | 6% | Explain Lakehouse, Delta Lake, Unity Catalog, choose compute |
| Data Ingestion and Loading | 21% | Batch/stream/incremental, Auto Loader, COPY INTO, Lakeflow Connect |
| Data Transformation and Modeling | 22% | PySpark/SQL transformations, joins, dedup, aggregations, Gold objects, quality |
| Lakeflow Jobs | 16% | DAGs, dependencies, schedules, triggers, retries, branching/looping |
| CI/CD | 10% | Git folders, branches/PRs, Declarative Automation Bundles, CLI, targets |
| Troubleshooting/Monitoring/Optimization | 10% | Run history, Spark UI, skew, shuffle, spill, OOM, Liquid Clustering |
| Governance and Security | 15% | Managed/external, privileges, row/column controls, ABAC, sharing |

## 2. Platform and compute

- **Lakehouse:** combines data-lake flexibility with warehouse-style management/performance. Delta Lake supplies ACID transactions, schema enforcement/evolution, time travel, and scalable metadata handling.
- **Unity Catalog (UC):** centralized governance for data and AI assets: catalogs, schemas, tables, views, volumes, functions, permissions, lineage, and auditing.
- **SQL warehouse:** SQL/BI and analyst queries.
- **Job compute:** isolated compute for scheduled or orchestrated workloads; use job-specific compute where appropriate.
- **All-purpose / interactive compute:** development, exploration, debugging, and collaboration; typically not the best default for recurring production jobs.
- **Serverless:** managed compute with less infrastructure administration; availability and constraints depend on workload and workspace.

## 3. Ingestion decision table

| Pattern | Best fit | Key point / trap |
|---|---|---|
| Batch read | Finite/static dataset | Re-read a bounded input; simple and explicit |
| Structured Streaming | Continuous or incremental stream source | Checkpoint tracks progress/state; one checkpoint per independent stream |
| Auto Loader (`cloudFiles`) | Incremental discovery of new files in cloud object storage | Supports schema inference/evolution; schema state and checkpoint matter |
| `COPY INTO` | Incremental/idempotent file ingestion into a Delta table | Tracks files already loaded; good for SQL-first file loads |
| Lakeflow Connect | Managed/standard connectors for supported enterprise/SaaS sources | Choose when an existing connector meets source/CDC needs; don't confuse with file ingestion |
| JDBC/ODBC/REST | Direct database/API integration | Manage credentials, pagination/partitioning, rate limits, and incremental watermarking |

### Auto Loader pattern (JSON)

```python
from pyspark.sql import functions as F

source = "/Volumes/<catalog>/<schema>/<volume>/incoming/claims"
schema_path = "/Volumes/<catalog>/<schema>/<volume>/state/claims_schema"
checkpoint_path = "/Volumes/<catalog>/<schema>/<volume>/state/claims_checkpoint"

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .option("cloudFiles.schemaLocation", schema_path)
      .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
      .load(source))

query = (df.writeStream
         .option("checkpointLocation", checkpoint_path)
         .trigger(availableNow=True)
         .toTable("<catalog>.<schema>.bronze_claims_from_files"))
```

- `cloudFiles.format` is the source file format.
- `cloudFiles.schemaLocation` stores inferred/evolving schema state.
- `checkpointLocation` stores streaming progress/state; don't delete it casually.
- `addNewColumns` can stop a stream with an unknown-field schema exception; after the schema is updated, restart the stream.
- In Lakeflow pipelines, checkpoint and schema management are generally handled by the pipeline engine; understand the Auto Loader concept and options.
- Do not reuse the same checkpoint for independent streams.

### COPY INTO pattern

```sql
COPY INTO main.analytics.bronze_events
FROM '/Volumes/main/analytics/landing/events'
FILEFORMAT = JSON
FORMAT_OPTIONS ('multiLine' = 'false')
COPY_OPTIONS ('mergeSchema' = 'true');
```

`COPY INTO` is incremental for files it tracks; rerunning it avoids reloading already processed files. Auto Loader is generally better for scalable, continuously arriving file streams and schema evolution workflows.

## 4. Medallion and transformation patterns

- **Bronze:** raw source-shaped landing, retain provenance, avoid destructive cleansing.
- **Silver:** cleaned, typed, deduplicated, validated, conformed, joined data.
- **Gold:** business-ready aggregates, facts/dimensions, metrics, and serving structures.

### PySpark quick patterns

```python
from pyspark.sql import functions as F, Window

# Select / rename / cast / filter
clean = (df.select("claim_id", "policy_id", "amount", "updated_at")
           .withColumn("amount", F.col("amount").cast("decimal(12,2)"))
           .filter(F.col("amount").isNotNull() & (F.col("amount") >= 0)))

# Latest record per business key
w = Window.partitionBy("claim_id").orderBy(F.col("updated_at").desc())
latest = (df.withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") == 1).drop("rn"))

# Aggregation
metrics = (df.groupBy("region")
             .agg(F.countDistinct("claim_id").alias("claims"),
                  F.sum("amount").alias("total_amount"),
                  F.avg("amount").alias("avg_amount"),
                  F.approx_count_distinct("policy_id").alias("approx_policies")))

# Join; broadcast only when one side is genuinely small
joined = large_df.join(F.broadcast(small_dim_df), "product_id", "left")

# Flatten array column
exploded = df.select("claim_id", F.explode_outer("line_items").alias("item"))

# Union: same column order/schema expected
combined = df_a.unionByName(df_b, allowMissingColumns=True)
```

- `count(*)` counts rows; `count(column)` ignores nulls; `countDistinct(column)` counts unique non-null values.
- `sum(id)` is not a count. For unique invoices, use `countDistinct(invoice_id)`.
- `dropDuplicates([key])` removes duplicate keys but does not express which record wins. Use a window when the latest/highest-priority record must survive.
- `left` join preserves every left row; unmatched right columns become null. `inner` retains only matches. `cross` join creates combinations and can explode row counts.
- `union` aligns by position; `unionByName` aligns by column name. Use `allowMissingColumns=True` only when missing columns should be filled with nulls.
- `explode` removes rows with null/empty arrays; `explode_outer` preserves the parent row with a null output.
- Transformations are lazy; actions such as `count`, `collect`, and writes trigger execution. Avoid unbounded `collect()` on large data.

### Gold objects: know the difference

| Object | Behavior | Use |
|---|---|---|
| View | Stores query definition; computes when queried | Logical abstraction, no separate stored result |
| Materialized view | Stores query results and refreshes to keep them current | Precomputed analytics/aggregations |
| Streaming table | Incremental table for streaming/continuous ingestion and processing | Incremental streaming pipelines |
| Delta table | Durable ACID table; batch or streaming reads/writes | General persisted data storage |

### Delta operations to recognize

```sql
-- Create or replace the table definition/data
CREATE OR REPLACE TABLE main.lab.claims (
  claim_id STRING, amount DECIMAL(12,2), claim_date DATE
) USING DELTA;

-- Append a row
INSERT INTO main.lab.claims VALUES ('C-100', 1250.00, DATE '2026-01-10');

-- Upsert based on business key
MERGE INTO main.lab.claims AS t
USING main.lab.claims_updates AS s
ON t.claim_id = s.claim_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- History and time travel
DESCRIBE HISTORY main.lab.claims;
SELECT * FROM main.lab.claims VERSION AS OF 3;

-- Reorganize files (does not replace a good data model)
OPTIMIZE main.lab.claims;
```

- `CREATE TABLE IF NOT EXISTS` does not replace an existing table; `CREATE OR REPLACE TABLE` replaces the definition/data.
- `INSERT` appends; `UPDATE` changes matching existing rows; `DELETE` removes matching rows; `MERGE` supports upsert logic.
- Time travel depends on retained log/data files. `VACUUM` removes obsolete files; do not use an unsafe retention override in production.
- Liquid Clustering is a modern data-layout option. Do not assume traditional partitioning + `ZORDER` is always the best design. Predictive optimization can automate maintenance for supported Unity Catalog managed tables.

## 5. Lakeflow Spark Declarative Pipelines

Current Python import:

```python
from pyspark import pipelines as dp

@dp.table(name="bronze_claims")
def bronze_claims():
    return spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").load("/Volumes/<catalog>/<schema>/<volume>/incoming/claims")

@dp.table(name="silver_claims")
@dp.expect_or_drop("valid_amount", "claim_amount >= 0")
def silver_claims():
    return (spark.readStream.table("bronze_claims")
            .filter("claim_id IS NOT NULL"))

@dp.materialized_view(name="gold_claim_summary")
def gold_claim_summary():
    return spark.read.table("silver_claims").groupBy("claim_status").count()
```

- Pipeline code declares datasets/flows; the pipeline engine builds and executes the dataflow graph.
- `@dp.table` is used for streaming-table style datasets; `@dp.materialized_view` for materialized views.
- Expectations support data-quality rules; choose whether to retain, drop, or fail on invalid rows based on the expectation behavior.
- `pyspark.pipelines` is the current module name; older examples may show `import dlt`. Know the naming transition and current syntax.

## 6. Lakeflow Jobs

- A job is a DAG of tasks; task dependencies determine order. Independent tasks can run in parallel.
- Common task types include notebook, SQL, pipeline, dashboard, and other supported workload types.
- Use retries for transient failures; retries do not fix deterministic code/data errors.
- Use branching/conditional tasks when later execution depends on an earlier result; looping supports repeated task execution patterns.
- **Scheduled trigger:** time-driven; use when cadence is fixed.
- **File arrival trigger:** use when new files land in a monitored Unity Catalog location.
- **Table update trigger:** use when upstream table changes should initiate downstream work.
- **Job completion trigger:** chain workflows based on upstream job completion.
- Set maximum concurrent runs carefully to prevent overlapping runs from causing contention or duplicate processing.

## 7. CI/CD and Declarative Automation Bundles

- Git folders are the workspace Git integration; use branches for isolated work, commits for version history, and pull requests for review/merge.
- Same code should be promotable across `dev`, `test`, and `prod`; environment-specific values belong in variables/target overrides, not hard-coded code paths.
- Declarative Automation Bundles (formerly Databricks Asset Bundles) package jobs, pipelines, and workspace resources as code.
- Common CLI sequence:

```bash
databricks bundle validate
databricks bundle deploy --target dev
databricks bundle run <job-key> --target dev
```

- `validate` checks configuration before deploy. `deploy` creates/updates resources in the target. A target represents a deployment context/workspace configuration.
- Keep secrets out of Git; use secret scopes or supported secret-management integrations.
- Bundle deployment identity includes bundle name, target, and deployer context; do not casually reuse the same identity for different deployments.

## 8. Troubleshooting and performance

| Symptom | Likely cause | Common action |
|---|---|---|
| One task/partition is much slower | Data skew / hot key | Inspect key distribution; skew handling/salting or AQE where appropriate |
| Large shuffle stage | Wide transformation, large join/aggregation | Reduce data early, choose join strategy, inspect shuffle partitions |
| Disk spill | Memory pressure during sort/aggregate/shuffle | Reduce data volume, improve partitioning/plan, increase suitable resources if justified |
| Executor OOM | Too much data per task, oversized partitions, memory pressure | Check executor logs/metrics, partition sizing, skew, caching, and workload size |
| Driver OOM | Collecting too much data, huge query plan/results | Avoid large `collect`, inspect driver-side operations |
| Job suddenly slower | Input growth, changed plan, skew, concurrency, cluster/runtime change | Compare run history and Spark UI stages against baseline |
| Cluster startup failure | Cloud capacity, policy, permissions, invalid config, library issue | Inspect event log, cluster configuration, init scripts, and library conflicts |

- `spark.sql.shuffle.partitions`: number of partitions for shuffle operations (subject to adaptive query execution behavior).
- `spark.sql.autoBroadcastJoinThreshold`: size threshold for automatic broadcast join selection; inspect actual plan rather than guessing.
- `spark.default.parallelism`: default parallelism for some RDD operations; not a universal fix for all SQL/DataFrame performance.
- Driver memory is not a fix for executor-side skew/OOM; diagnose which process fails.
- Spark UI: inspect Jobs → Stages → task duration, input/output, shuffle read/write, spill, and task distribution.

## 9. Unity Catalog governance and sharing

- Hierarchy: metastore → catalog → schema → table/view/volume/function.
- To read a table, a user generally needs `USE CATALOG` on the parent catalog, `USE SCHEMA` on the parent schema, and `SELECT` on the table/view. `USE CATALOG` and `USE SCHEMA` alone do **not** grant data read access.
- Common privileges: `SELECT` read, `MODIFY` write, `CREATE TABLE` create, `USE CATALOG`/`USE SCHEMA` reachability, `MANAGE` administration of an object. Privileges can inherit down the hierarchy.
- `GRANT` adds access; `REVOKE` removes a grant; `DENY` is an explicit denial feature (check current feature/edition/preview availability and exam wording).
- **Managed table:** Unity Catalog manages both metadata and underlying storage lifecycle. Dropping it normally removes the table data after retention rules.
- **External table:** data files live at a storage location managed outside the table lifecycle; dropping the table removes metadata but does not delete the external files.
- **Row filter:** decides which rows a user can see.
- **Column mask:** transforms/hides selected column values.
- **ABAC:** policies apply based on governed tags/attributes at a broader scope; useful to apply consistent row filters/column masks across many tables. ABAC does not itself replace base object privileges.
- **Delta Sharing:** secure sharing/read access to data with recipients, including cross-organization/cross-platform cases; it is not a general read/write ACL mechanism on the provider's source tables.
- **Lakehouse Federation:** query external databases in place through connections/foreign catalogs rather than first ingesting every dataset.

## 10. Common exam traps

1. Confusing `count` with `countDistinct`, or `sum(id)` with invoice count.
2. Assuming `dropDuplicates` keeps the latest row; it does not guarantee that.
3. Forgetting `USE CATALOG` and `USE SCHEMA` in addition to `SELECT`.
4. Treating Auto Loader's schema location and the streaming checkpoint as interchangeable.
5. Reusing a checkpoint across separate streaming queries.
6. Choosing a time schedule when the requirement is “run when a source table changes” or “when files arrive.”
7. Believing a retry repairs invalid data or deterministic code errors.
8. Confusing a view with a materialized view or a streaming table.
9. Using `CREATE TABLE IF NOT EXISTS` when an existing table must be replaced.
10. Assuming ABAC grants base access; it applies policy-based restrictions/controls in addition to ordinary object privileges.
11. Confusing managed/external metadata lifecycle with actual storage lifecycle.
12. Using `collect()` on large datasets or blindly increasing memory without diagnosing the Spark UI.
