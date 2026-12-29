Now that Cell 3 contains dependency verification and reusable configuration variables, provide a single clean batch execution cell for the final Databricks job notebook.
- Reuse the Cell 3 configuration variables without duplicating hardcoded values.
- Support SMOKE_TEST, FULL_DRY_RUN, FULL_WRITE and RERUN_VALIDATION.
- Support AUTO and MANUAL snapshot modes.
- Support Databricks job parameters for environment, snapshot mode, scoring date, feature Delta version, execution mode and output catalog/schema/table.
- Keep writes disabled by default.
- Preserve DEV_PROVISIONAL and BUSINESS_RELEASE authorization safeguards.
- Preserve the existing SHAP, model selection, MERGE and validation logic.
- Ensure the batch modules are imported from the correct deployment directory.
- Execute the scoring pipeline only once per job run.
- Identify temporary validation and table creation cells that should be excluded from the scheduled job notebook.

Provide the complete execution cell. Do not modify existing Python modules, retrain the model or execute database writes.
