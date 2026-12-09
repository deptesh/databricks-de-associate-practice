# Declarative Automation Bundles notes

The actual `databricks.yml` is at the root of this project so the notebook paths resolve inside the project. This folder keeps supplementary notes only.

1. Copy the entire project into a local Git working folder (or create the bundle within a Git folder).
2. Keep the root-level `databricks.yml` in the bundle project root.
3. Replace the workspace host and cluster ID placeholders in the `dev` target.
4. Install and authenticate the current Databricks CLI using your personal development workspace profile.
5. From the project root, run:

```bash
databricks bundle validate
databricks bundle deploy --target dev
databricks bundle run claims_medallion_job --target dev
```

The example uses an existing cluster ID for clarity. Use the resource and compute model supported by your own workspace; Free Edition may have different compute/deployment restrictions. Do not deploy to an employer workspace without explicit authorization.
