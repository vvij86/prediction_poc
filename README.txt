## Databricks ML Runtime Compatibility

- DEV environment: Databricks Runtime 18 LTS ML.
- Verified MLflow version: 3.8.1.
- The shared cluster library dbt-databricks==1.9.0
  introduces dependency conflicts.

Known compatible dependency versions:
- databricks-sdk: 0.67.0
- pydantic: 2.10.6
- protobuf: 5.29.4

- Verify dependency and API compatibility before
  model training, evaluation and scoring.
- Prefer notebook-scoped dependency fixes.
- Do not automatically install or upgrade packages.
- Do not modify shared cluster libraries or restart
  shared clusters without approval.
- Do not bypass corporate Artifactory restrictions.
- Perform end-to-end smoke tests, including MLflow
  logging, before full-scale execution.
- Revalidate compatibility when the runtime changes.
