We are developing and testing in DEV, and I am the owner of the target schema.

Prepare a narrowly scoped DEV-only persistence testing approach using the following dedicated synthetic test table:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_persistence_test

Requirements:

1. Propose an explicit allowlist entry for this exact DEV test table, subject to my review. Do not allow arbitrary destinations or relax UAT/PROD restrictions.
2. Create a lightweight Databricks runtime test for the actual persist_output() function using synthetic data only.
3. Preserve existing business approval gates for actual scoring outputs. Do not fabricate approval evidence.
4. Use isolated test fixtures for testing approval-gate behaviour, including successful and rejected cases, without modifying actual approval records.
5. Validate initial insertion, same-month updates, new-month insertion, historical preservation, duplicate prevention, schema compatibility and Delta MERGE metrics capture.
6. Review existing feature engineering, Power BI sample output generation, business requirements and mapping documents to identify previously confirmed mappings and approvals. Do not request approvals again if valid evidence already exists.
7. Separate technical validation requirements from genuine pending business decisions.
8. Provide the complete Databricks runtime test cell and clearly list any proposed source code changes for review.
9. Do not write to mlchurnoutput, repeat the full-volume dry run, retrain the model or install dependencies.

Keep all changes minimal and compatible with the current Databricks runtime.
