# Databricks Certified Data Engineer Associate — Practice Pack

This pack is an original study aid aligned to the Databricks Certified Data Engineer Associate exam guide applicable from **4 May 2026**. It is not an official Databricks product or a collection of live exam questions.

## What's included

- `CHEAT_SHEET.md` — exam-focused concepts, comparison tables, SQL/PySpark patterns, and common traps.
- `PRACTICE_EXAM.md` — 45 original multiple-choice questions, balanced to the published domain weights.
- `ANSWER_KEY.md` — answers with concise reasoning. Attempt the exam before opening this file.
- `notebooks/00_bronze_seed.py` — generates deterministic synthetic policy and claims data in Delta tables.
- `notebooks/01_silver_transform.py` — standardizes, validates, deduplicates, and joins the Bronze data.
- `notebooks/02_gold_analytics.py` — creates Gold aggregates and demonstrates joins, metrics, and explain plans.
- `notebooks/03_delta_operations.py` — Delta MERGE, history, time travel, and optimization patterns.
- `notebooks/04_autoloader_template.py` — optional Auto Loader lab requiring a Unity Catalog Volume and JSON files.
- `pipelines/lakeflow_claims_pipeline.py` — Lakeflow Spark Declarative Pipelines Python example using the current `pyspark.pipelines` module.
- `sql/exam_sql_patterns.sql` — common SQL DDL/DML, Unity Catalog grants, and Delta patterns.
- `databricks.yml` — a Declarative Automation Bundles example that needs workspace-specific settings.
- `HANDS_ON_LABS.md` — sequence and expected outcomes.

## Recommended setup

Use a personal Databricks Free Edition workspace for practice. Do not use employer data, credentials, or company workspaces for this personal exercise.

1. Open your workspace and confirm that Unity Catalog is enabled and that you can create tables in a catalog/schema.
2. Create a schema named `de_associate_lab` in a catalog you can write to. The starter notebooks default to catalog `workspace`; change the `CATALOG` value near the top of each notebook if your workspace uses a different catalog.
3. Import the notebooks as Databricks source notebooks (or place the project in a Git folder). Run them in numeric order.
4. For the Auto Loader lab, create a Unity Catalog Volume and upload a few JSON files to the `incoming/claims` folder. Update the volume path in the notebook. This lab is optional; the core medallion lab does not need external cloud storage.
5. Read `CHEAT_SHEET.md`, take `PRACTICE_EXAM.md` under timed conditions (90 minutes), then check `ANSWER_KEY.md`.

## Notes on compatibility

- Databricks documentation and feature availability can vary by cloud, workspace edition, access mode, and Runtime. The core Bronze/Silver/Gold notebooks use common Spark and Delta APIs. Optional Auto Loader, Lakeflow pipeline, ABAC, and bundle labs may require features or permissions not enabled in every workspace.
- The pipeline sample is designed to be configured as a Lakeflow Spark Declarative Pipeline, not run as a normal notebook. Pipeline code is declarative and may be evaluated multiple times by the pipeline engine.
- The root-level `databricks.yml` is an exam-learning bundle template, not a one-click deployment. Set the workspace host and cluster ID, install/configure the Databricks CLI, then validate before deploying.

## Official references

- Certification page: https://www.databricks.com/learn/certification/data-engineer-associate
- Current exam guide: https://www.databricks.com/sites/default/files/2026-03/databricks-certified-data-engineer-associate-exam-guide-may-4-2026.pdf
- Databricks Free Edition: https://docs.databricks.com/aws/en/getting-started/free-edition
- Auto Loader: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/
- Lakeflow pipeline Python reference: https://docs.databricks.com/aws/en/ldp/developer/python-ref
- Lakeflow Jobs triggers: https://docs.databricks.com/aws/en/jobs/triggers
- Declarative Automation Bundles: https://docs.databricks.com/aws/en/dev-tools/bundles/
- Unity Catalog privileges: https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference

## Suggested exam readiness bar

Aim for at least **80% on two different timed attempts**, and be able to explain why every incorrect option is wrong. This is a study target, not a Databricks passing-score claim.
