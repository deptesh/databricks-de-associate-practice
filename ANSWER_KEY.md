# Mock Exam — Answer Key and Explanations

Do not treat this as the official exam answer key. The questions are original practice questions.

| Q | Answer | Why |
|---:|:---:|---|
| 1 | B | Delta Lake provides ACID transactions, schema enforcement, and versioned table history/time travel. |
| 2 | B | Job-specific compute isolates recurring production workloads from interactive development. |
| 3 | A | Unity Catalog centralizes data governance, permissions, discovery, and lineage. |
| 4 | B | Auto Loader (`cloudFiles`) incrementally discovers new files and supports schema inference/evolution. |
| 5 | B | A checkpoint records streaming progress and state for fault recovery. |
| 6 | B | `addNewColumns` can stop the stream as the schema evolves; restart after schema state is updated. |
| 7 | A | `COPY INTO` incrementally loads files and tracks files already processed. |
| 8 | A | Lakeflow Connect provides managed/standard connectors for supported enterprise sources. |
| 9 | B | `explode_outer` preserves a parent row when its array is null or empty. |
| 10 | A | A persisted watermark plus bounded predicate supports incremental extraction and avoids full-table scans. |
| 11 | A | A finite, one-time export is a natural batch workload. |
| 12 | A | Auto Loader's rescued data column can retain unexpected/mismatched data for inspection. |
| 13 | C | Window ordering makes the retained row deterministic and explicitly keeps the latest update. |
| 14 | C | Unique invoices require `countDistinct(invoice_id)`. |
| 15 | B | A left outer join preserves all left-side customers even without a matching order. |
| 16 | B | `unionByName` aligns columns by name rather than position. |
| 17 | A | `explode` converts array elements into separate rows. Use `explode_outer` when null/empty parent rows must be retained. |
| 18 | B | A materialized view stores query results for refreshed analytics; a normal view stores only the query definition. |
| 19 | A | Lakeflow pipeline expectations express named data-quality rules and how invalid rows are handled. |
| 20 | A | Broadcasting a genuinely small dimension can avoid shuffling the large side for the join. |
| 21 | B | Uneven key distribution creates data skew and long-running tasks. |
| 22 | B | `CREATE OR REPLACE TABLE` replaces the existing table definition/data; `IF NOT EXISTS` leaves an existing table unchanged. |
| 23 | B | Lakeflow Jobs represent task dependencies as a DAG. |
| 24 | B | File arrival triggers run when files arrive in a monitored Unity Catalog location. |
| 25 | A | A table update trigger is designed to react to source table updates. |
| 26 | A | Retries are appropriate for transient failures, with bounded retry count/delay. |
| 27 | A | Conditional/branching task control flow sends execution down paths based on prior task outcomes. |
| 28 | B | A table update trigger is event-driven; a schedule runs by clock time regardless of source readiness. |
| 29 | A | Maximum concurrent runs controls overlap and contention between runs of a job. |
| 30 | B | Git folders and feature branches support version control and pull-request review. |
| 31 | A | Declarative Automation Bundles package Databricks resources and deployment configuration as code. |
| 32 | A | `databricks bundle validate` checks bundle configuration before deployment. |
| 33 | B | Targets, variables, and overrides let one codebase be promoted through environments. |
| 34 | C | Credentials should be held in approved secret management, not source control or notebook text. |
| 35 | A | A hot key/uneven distribution causes skewed partitions and straggler tasks. |
| 36 | A | Spill indicates execution memory pressure, commonly from large partitions, shuffles, sorts, or aggregations. |
| 37 | B | `collect()` brings all rows to driver memory; keep large processing distributed. |
| 38 | A | Predictive optimization automates supported maintenance such as optimization for Unity Catalog managed tables. |
| 39 | A | Read access generally needs the parent usage privileges (`USE CATALOG`, `USE SCHEMA`) plus `SELECT`. |
| 40 | B | Dropping an external table removes its catalog metadata, not the external files. |
| 41 | B | A row filter restricts which rows are visible to a principal. |
| 42 | A | A column mask changes the returned value for a protected column. |
| 43 | A | ABAC policies use governed tags/attributes for centrally applied controls across tables. |
| 44 | A | Delta Sharing enables controlled data sharing; it does not give the recipient write privileges on the provider's source tables. |
| 45 | A | Lakehouse Federation supports querying external databases in place through governed connections/foreign catalogs. |

## Score interpretation (personal study guidance, not official scoring)

- **40–45:** strong readiness on this original set; review every explanation and validate through hands-on labs.
- **36–39:** close; revisit missed domains and take another timed attempt.
- **30–35:** review the cheat sheet and run the relevant labs before another attempt.
- **Below 30:** prioritize core ingestion, transformations, Jobs, and governance concepts before booking.

A score on this practice test cannot predict the official result; exam question difficulty and scoring are not equivalent.
