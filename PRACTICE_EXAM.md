# Databricks Certified Data Engineer Associate — Original Mock Exam

**45 questions · 90 minutes · multiple choice · one best answer per question**

This is an original practice test, not a reproduction of the live exam or a claim about the official scoring threshold. It is organized to mirror the published domain weights. Do not use notes while taking it. Record one answer (A–D) for every question, then check `ANSWER_KEY.md`.

Suggested pacing: about 2 minutes per question, leaving 5–10 minutes to review flagged questions.

---

## Domain 1 — Databricks Intelligence Platform (Questions 1–3)

**1.** A data engineering team stores curated datasets in Delta tables. They need ACID transactions, schema enforcement, and the ability to query an earlier table version after an accidental update. Which capability primarily provides these table features?

A. Unity Catalog
B. Delta Lake
C. Lakeflow Jobs
D. Databricks SQL warehouse

**2.** A team needs an environment for scheduled nightly ETL that should be isolated from interactive analyst experimentation. Which compute choice is generally the best fit?

A. An interactive all-purpose cluster shared by analysts
B. Job-specific compute associated with the scheduled workload
C. A SQL warehouse for every PySpark notebook task
D. The driver's local Python process

**3.** A company wants centralized permissions, data discovery, lineage, and governance across catalogs, schemas, tables, and other data assets. Which Databricks capability is designed for this?

A. Unity Catalog
B. Auto Loader
C. Spark UI
D. Delta Sharing recipient profile

## Domain 2 — Data Ingestion and Loading (Questions 4–12)

**4.** A cloud storage location receives thousands of new JSON files each day. The pipeline should incrementally discover new files, infer schema, and support schema evolution. Which approach is the best fit?

A. Read the entire directory with `spark.read` every hour
B. Auto Loader using the `cloudFiles` source
C. Run `collect()` on the directory listing
D. Create a SQL view over the storage path and refresh it manually

**5.** In a Structured Streaming query, what is the main purpose of the checkpoint location?

A. Store the source file schema only
B. Store streaming progress and state so the query can recover consistently
C. Store the final Delta table's data files
D. Store the cluster's driver logs permanently

**6.** An Auto Loader stream uses `cloudFiles.schemaEvolutionMode = addNewColumns`. A new source column appears and the stream stops with an unknown-field schema exception. What is the expected response?

A. Delete the target table and recreate the workspace
B. Update schema state and restart the stream so it can continue with the evolved schema
C. Reuse the checkpoint for a different source
D. Change the source format to ORC, which supports all schema changes

**7.** A SQL-first batch process periodically ingests files from cloud object storage into a Delta table. It should avoid reloading files already processed by previous runs. Which command is designed for this incremental file-loading pattern?

A. `COPY INTO`
B. `VACUUM`
C. `OPTIMIZE`
D. `RESTORE`

**8.** A company wants to ingest data incrementally from a supported SaaS business application and prefers a managed connector over writing and maintaining custom API pagination code. Which Databricks capability should it evaluate first?

A. Lakeflow Connect
B. Spark UI
C. Liquid Clustering
D. Delta time travel

**9.** A JSON source contains an array named `line_items`. The engineer needs one output row per array element but must preserve a parent row when the array is null or empty. Which PySpark function is the best fit?

A. `explode`
B. `explode_outer`
C. `collect_list`
D. `approx_count_distinct`

**10.** A source relational database exposes millions of records through JDBC. The pipeline must extract incrementally without repeatedly scanning the entire table. Which design is most appropriate?

A. Use a persisted watermark such as `updated_at` or an increasing key, apply a bounded predicate, and orchestrate the extraction
B. Use `SELECT *` with no predicate for every run
C. Call `collect()` on the complete source table before writing
D. Use `VACUUM` on the source database

**11.** A dataset is a fixed one-time export that will be processed once and does not require incremental arrival detection. Which ingestion pattern is simplest?

A. Batch read
B. Continuous streaming with an always-running trigger
C. File-arrival job trigger without an ingestion task
D. Table-update trigger on an unrelated table

**12.** A JSON feed occasionally contains fields with unexpected types. The team wants to preserve malformed/unexpected values for later review rather than silently losing them. Which Auto Loader feature is most relevant?

A. Rescued data column
B. Broadcast join
C. `VACUUM`
D. `ZORDER BY`

## Domain 3 — Data Transformation and Modeling (Questions 13–22)

**13.** A claims table contains multiple records per `claim_id`. The requirement is to keep the record with the latest `updated_at`. Which approach is the most deterministic?

A. `dropDuplicates(["claim_id"])` without ordering
B. Group by `claim_id` and sum all columns
C. Use `row_number()` over a window partitioned by `claim_id` and ordered by `updated_at` descending, then keep row 1
D. Use `distinct()` on the entire row

**14.** A daily report needs total billed amount and the number of unique invoices per billing date. Which expression correctly calculates the unique invoice count?

A. `sum("invoice_id")`
B. `count("invoice_id")`
C. `countDistinct("invoice_id")`
D. `avg("invoice_id")`

**15.** A customer table is the left DataFrame. The engineer needs to retain every customer, including customers with no matching order. Which join should be used?

A. Inner join
B. Left outer join
C. Cross join
D. Left semi join

**16.** Two DataFrames contain the same logical columns but their column order differs. The engineer wants matching by column name, not position. Which operation should be used?

A. `union`
B. `unionByName`
C. `crossJoin`
D. `intersectAll`

**17.** A Silver dataset has an array of event codes. The engineer wants to turn the array into individual rows. Which operation should be used?

A. `explode`
B. `pivot`
C. `broadcast`
D. `repartitionByRange`

**18.** A BI dashboard repeatedly queries an expensive aggregate. The team wants the aggregate result persisted and refreshed rather than recomputed as a plain logical query each time. Which object is the best fit?

A. Ordinary view
B. Materialized view
C. Temporary local Python variable
D. External location

**19.** A pipeline needs to enforce a data-quality rule that `claim_amount` must be non-negative. In a Lakeflow pipeline, which capability is designed for named data-quality rules with configurable handling of invalid rows?

A. Pipeline expectations
B. Delta Sharing
C. Liquid Clustering
D. Git branch protection

**20.** A large fact DataFrame joins a small dimension DataFrame. The dimension is safely small enough to fit in executor memory. Which optimization may reduce shuffle for the join?

A. Broadcast the small dimension DataFrame
B. Convert the dimension to a cross join
C. Increase driver memory only
D. Call `collect()` on the fact DataFrame

**21.** A Spark job has a shuffle stage where one task runs far longer than the others because many records share the same join key. What is this a classic example of?

A. Schema enforcement
B. Data skew
C. Delta time travel
D. Checkpoint corruption

**22.** An administrator must recreate a table definition and replace the existing table of the same name. Which SQL statement is appropriate?

A. `CREATE TABLE IF NOT EXISTS ...`
B. `CREATE OR REPLACE TABLE ...`
C. `INSERT INTO ...`
D. `DESCRIBE HISTORY ...`

## Domain 4 — Working with Lakeflow Jobs (Questions 23–29)

**23.** A workflow contains Bronze, Silver, and Gold notebook tasks. Silver must run after Bronze, and Gold must run after Silver. How should this be modeled?

A. Three unrelated jobs with no dependencies
B. A Lakeflow Job DAG with task dependencies Bronze → Silver → Gold
C. One task that starts all notebooks simultaneously
D. A table privilege grant

**24.** A job should start when new files arrive in a Unity Catalog Volume. Which trigger is designed for this requirement?

A. Scheduled trigger
B. File arrival trigger
C. Table update trigger
D. Manual trigger only

**25.** A downstream job should run when a specific source Delta table is updated. Which trigger is the most direct fit?

A. Table update trigger
B. File arrival trigger on an unrelated folder
C. Weekly scheduled trigger only
D. Cluster restart trigger

**26.** A task occasionally fails because of a temporary service issue, but a rerun usually succeeds. What should the engineer configure?

A. A retry policy with sensible limits and delay
B. A permanent increase in all cluster memory
C. Delete the input data after each failure
D. Remove all task dependencies

**27.** A workflow should run a data-quality task, then send invalid data to a quarantine task and valid data to a publishing task based on the quality result. Which capability is most relevant?

A. Conditional/branching task control flow
B. A cross join
C. A Delta Sharing recipient
D. A schema inference sample size

**28.** A source table is updated unpredictably during the day. The downstream job should run when the update happens rather than every 15 minutes regardless of data availability. Which trigger is preferable?

A. Time-based schedule
B. Table update trigger
C. One-time manual run
D. Continuous trigger for a batch SQL task

**29.** A job is triggered frequently, but a previous run may still be active. The engineer wants to prevent overlapping runs from competing for the same target data. Which setting should be reviewed?

A. Maximum concurrent runs / job concurrency settings
B. `spark.sql.autoBroadcastJoinThreshold`
C. `cloudFiles.schemaLocation`
D. `delta.logRetentionDuration`

## Domain 5 — Implementing CI/CD (Questions 30–34)

**30.** A developer needs to isolate a feature, commit changes, request review, and merge the approved work into the main branch. Which workflow is appropriate?

A. Edit production notebooks directly
B. Use a Git folder, feature branch, commits, and pull request
C. Copy notebook output into a spreadsheet
D. Use Delta time travel as source control

**31.** A team wants jobs, pipelines, and related Databricks workspace resources defined and deployed as code. Which feature is intended for this?

A. Declarative Automation Bundles
B. Auto Loader schema inference
C. Spark UI event timeline
D. Delta Sharing

**32.** Before deploying a bundle, the engineer wants to check that its configuration is valid. Which CLI command should run first?

A. `databricks bundle validate`
B. `databricks bundle vacuum`
C. `databricks table restore`
D. `databricks cluster repair`

**33.** The same project must deploy to development, test, and production with different workspace-specific settings. What is the recommended approach?

A. Hard-code separate copies of the notebooks for each environment
B. Use bundle targets, variables, and target overrides
C. Store each environment's code in a different personal laptop folder only
D. Modify the source code manually before every deployment

**34.** A developer needs to store a deployment token for a CI/CD workflow. What is the safest practice?

A. Commit the token to the public Git repository
B. Paste the token into a notebook cell
C. Use an approved secret-management mechanism and avoid committing credentials
D. Put the token in a table name

## Domain 6 — Troubleshooting, Monitoring, and Optimization (Questions 35–38)

**35.** Spark UI shows one task in a shuffle stage taking much longer than the others. The associated join key distribution is highly uneven. What is the most likely issue?

A. Data skew
B. Delta Sharing
C. Missing `USE SCHEMA`
D. A malformed bundle target

**36.** A wide aggregation repeatedly spills intermediate data to disk. What does this most commonly indicate?

A. The operation's memory demand exceeds available execution memory, often due to partition size or plan characteristics
B. The source schema has a new string column
C. A Git pull request is unapproved
D. A table has too many Unity Catalog grants

**37.** The driver process runs out of memory after the notebook calls `collect()` on a very large DataFrame. What is the best correction?

A. Increase only executor memory
B. Avoid collecting the full dataset to the driver; aggregate or limit distributed results instead
C. Increase the number of users in Unity Catalog
D. Run `VACUUM` before collecting

**38.** A Unity Catalog managed table needs ongoing file-layout maintenance. The team wants Databricks to automate routine optimization where supported. Which feature should it understand?

A. Predictive optimization
B. Delta Sharing
C. Row filter UDF
D. Git merge strategy

## Domain 7 — Governance and Security (Questions 39–45)

**39.** An analyst group should query all tables in a schema. Which set of privileges is generally required for reading those tables through Unity Catalog?

A. `USE CATALOG` on the parent catalog, `USE SCHEMA` on the schema, and `SELECT` on the tables or schema
B. `MODIFY` on the catalog only
C. `CREATE TABLE` on the schema only
D. `MANAGE` on the metastore only

**40.** A team drops a Unity Catalog external table. What normally happens to the underlying files at its external storage location?

A. They are automatically deleted with the metadata in all cases
B. The table metadata is dropped, but the external data files remain
C. They are copied into a managed table automatically
D. They are shared publicly

**41.** A dataset contains rows for multiple sales regions. Each regional analyst should see only rows for their assigned region. Which security feature directly filters rows at query time?

A. Column mask
B. Row filter
C. Delta time travel
D. Liquid Clustering

**42.** A salary column should display a masked value to users who do not have permission to see the original amount, while other columns remain visible. Which feature is the most direct fit?

A. Column mask
B. File-arrival trigger
C. Broadcast join
D. Table partitioning

**43.** An organization wants a centrally defined policy to apply row filters or column masks automatically to many tables based on governed tags. Which model is designed for this?

A. ABAC in Unity Catalog
B. Manual notebook parameters only
C. A SQL warehouse size setting
D. Auto Loader checkpointing

**44.** A data provider wants to securely share selected datasets with an external partner, without granting the partner write access to the provider's source tables. Which capability is the best fit?

A. Delta Sharing
B. `GRANT MODIFY` on the source table
C. A shared interactive cluster
D. A cross join

**45.** Analysts need to query data in an external database in place, without first ingesting all of it into the lakehouse. Which feature should be considered?

A. Lakehouse Federation
B. Auto Loader
C. Liquid Clustering
D. Delta `VACUUM`

---

**End of exam.** Stop here and record your score before opening `ANSWER_KEY.md`.
