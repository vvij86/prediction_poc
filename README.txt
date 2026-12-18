One correction is required in the current implementation.

The DEV ground truth dataset marked PENDING_VERIFICATION must remain usable for explicitly authorized DEV model development, including temporal splitting, model training, validation, hyperparameter tuning and internal testing.

The verification status is intended to document outstanding confirmations, not prevent authorized DEV model development.

Continue to enforce:

- Separate QA dataset isolation and authorization.
- Exclusion of reserved QA snapshots from all model development activities.
- Production approval and publication controls.
- Accurate verification metadata.
- Existing six-month workflow compatibility.

Do not modify churn classification logic or introduce additional tables, configuration layers or frameworks.

Make only the minimum necessary correction to the newly introduced guards.

Provide the exact Databricks cell for full DEV ground truth generation and the associated validation queries.

Do not execute the pipeline, install dependencies or perform unnecessary iterations.
