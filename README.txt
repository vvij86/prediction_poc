06_ml_mscs_mrt_batch_scoring_job



Review the existing MRT batch pipeline Python modules, repository instructions and 06_ml_mscs_mrt_batch_job_execution notebook.

Create a fresh, clean Databricks batch scoring job notebook named 06_ml_mscs_mrt_batch_scoring_job, containing only five cells.

Cell 1: Existing verified dependency installation with the same pinned package versions.
Cell 2: Python restart.
Cell 3: Runtime dependency verification, deployment directory resolution and reusable default configuration.
Cell 4: Databricks job parameters and validation.
Cell 5: Single execution of the existing batch pipeline entry point using validated parameters.

Requirements:
- Reuse existing Python modules. Do not duplicate scoring, SHAP, mapping or MERGE logic.
- Support SMOKE_TEST, FULL_DRY_RUN, FULL_WRITE and RERUN_VALIDATION.
- Support MANUAL and AUTO snapshot modes.
- AUTO must resolve the previous calendar month-end using the configured business timezone and trusted snapshot registry.
- MANUAL must support explicit scoring date and feature Delta version.
- Parameterize environment, snapshot mode, scoring date, feature version, snapshot registry, execution mode, smoke limit, output catalog/schema/table, persistence mode, persistence scope, write enabled and evidence file.
- Default to DEV, SMOKE_TEST, MANUAL, 1000 records, snapshot 2025-10-31, feature Delta version 31 and DRY_RUN with writes disabled.
- Default DEV destination is mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev.
- Preserve candidate SHAP configuration with 546 booster features and 546 slots.
- Preserve all owner-review, evidence, authorization, destination allowlist, population coverage and MERGE safeguards.
- Fail safely when mandatory configuration or approvals are missing.
- Keep environment-specific paths configurable for future UAT and PROD deployment.
- Verify all CLI arguments against the actual execution module.
- Execute the scoring pipeline exactly once through the notebook.
- Exclude all historical experimental cells, synthetic tests, manual table creation and ad hoc SQL queries.

Provide the complete five-cell notebook. Verify syntax, variable dependencies, module imports and argument compatibility.

Do not modify the existing notebook or Python modules, retrain the model, execute scoring, create output tables or perform database writes.
