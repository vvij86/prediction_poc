All seven synthetic MERGE runtime validation checks have passed successfully. The full batch scoring dry run was also completed successfully earlier.

We are now ready to persist the actual batch scoring output.

Review the existing batch execution implementation and provide the updated Cell 3 for actual full-volume scoring and MERGE persistence.

Keep the existing configuration:

- Input mode: FEATURE_TABLE
- Scoring date: 2025-10-31
- Feature Delta version: 31
- Candidate SHAP enabled
- Expected booster features: 546
- Expected slot count: 546
- Snapshot mode: MANUAL
- Target table: mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput

Requirements:

- Verify the exact supported execution and persistence mode arguments from the existing code. Do not assume argument values.
- Perform target table existence, schema and compatibility checks before writing.
- Use MERGE persistence to prevent duplicates and preserve historical snapshots.
- Ensure full-volume scoring without the smoke limit restricting the output.
- Do not overwrite, truncate or drop the actual output table.
- Do not modify the model or retrain it.
- Update execution status messages to correctly indicate that database writes are enabled.
- Provide the complete updated Cell 3 and a separate post-execution SQL validation cell covering record count, duplicate keys, scoring date, null probabilities, risk band distribution and model version.
- Do not execute anything locally or install dependencies.

I will manually review and execute the cells in Databricks.
