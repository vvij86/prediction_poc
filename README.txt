
Investigate a focused Databricks Python script job
runtime issue in the existing batch preflight.

The Databricks job completed successfully, but the
MLflow artifact inspection returned ModuleNotFoundError
for all three required artifacts:

- dev_feature_contract.json
- dev_candidate_metadata.json
- dev_scoring_contract.json

The output also reports:

configured_model_path_listed = False
contract_validation = blocked_artifacts_unavailable
entries_inspected = 0

The current exception handling reports only the
exception type, not the actual missing module name.

Inspect the existing MLflow imports and artifact
inspection implementation in the batch Python files.

Make a minimal diagnostic enhancement to report:

- Exact missing module name using exception.name
  when available.
- Sanitized exception message.
- Which import or artifact operation failed.
- Python runtime version.
- Python executable.
- MLflow import availability and version.
- XGBoost import availability and version.
- Databricks SDK import availability, if required.

Do not log secrets or credentials.

Determine whether the failed operation is caused by:

- MLflow itself being unavailable.
- A missing transitive dependency.
- An incorrect import path.
- An unavailable Databricks-specific dependency.

Do not assume artifacts are missing when their
inspection failed due to an import error.

Do not install any libraries automatically.
Do not change cluster configuration.
Do not retrain models.
Do not change the model URI.
Do not modify output mappings.
Do not enable output writes.
Do not create any new files or subfolders.

Keep the existing preflight parameters unchanged.

Also distinguish clearly in the diagnostic summary
between successful execution and failed mandatory
dependency checks.

Perform local syntax validation and provide the
minimal changes made.
