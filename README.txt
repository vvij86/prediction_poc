Implement the revised multi-horizon ground truth generation for the existing Member Retention Analytics ML pipeline.

Follow ".github/copilot-instructions.md" and reuse the existing project architecture.

1. Current implementation status

- AccountEngagementWeb feature implementation is completed.
- Historical feature generation and validation have passed on Databricks Serverless.
- The revised feature table contains 28 monthly snapshots from April 2024 to July 2026, with 92 features and 98 total columns.
- The temporary web source is incomplete and suitable only for development.

2. Feature source

Use the existing persisted table:

"mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2"

Do not regenerate historical features or modify this table.

3. Multi-horizon ground truth

Sai has confirmed using 1, 2 and 3 calendar months instead of 30, 60 and 90 days.

Implement all three target columns in the same ground truth dataset:

- "target_churn_1m"
- "target_churn_2m"
- "target_churn_3m"

Use month-end aligned outcome windows. The outcome starts on the day after as_of_date and ends on the last day of the respective future calendar month.

Example for snapshot 31-Jan-2025:

- 1m outcome ends 28-Feb-2025.
- 2m outcome ends 31-Mar-2025.
- 3m outcome ends 30-Apr-2025.

Calculate the qualifying churn event once wherever possible and reuse it across all three horizons to avoid unnecessary repeated source processing.

Make the supported horizons configurable.

4. Ground truth snapshot allocation

Proposed common labelled snapshot scope:

30-Apr-2024 to 31-Jan-2026 — 22 monthly snapshots.

ML development dataset:

30-Apr-2024 to 30-Nov-2025 — 20 snapshots.

Independent QA holdout:

- 31-Dec-2025
- 31-Jan-2026

Verify reliable outcome coverage through 30-Apr-2026 before accepting this allocation. Do not assume that the maximum available exit date establishes complete outcome coverage.

If coverage is insufficient, report the blocker and do not silently change the snapshot allocation or assign incomplete outcomes as non-churn.

Confirm that the proposed QA snapshots have not been used for previous model fitting, tuning or evaluation. Report any uncertainty.

5. Destination tables

Create two separate persistent Delta tables:

"mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_1m_2m_3m"

"mer_wealth_dev.mer_wealth_mra_mlops.member_retention_qa_ground_truth_1m_2m_3m"

Both tables must have the same schema.

Physically exclude the QA snapshots from the ML development table.

Maintain one row per account_id per as_of_date. Preserve the complete eligible account population without sampling.

Protect the QA table from accidental overwrite or inclusion in model development.

Make source and destination table names configurable.

6. Existing churn business rules

Preserve the latest implemented business rules without modification.

Specifically:

- Continue using exitDateRecorded as the authoritative exit date.
- Preserve qualifying full exit, full withdrawal and full external rollover rules.
- Preserve internal transfer and deceased-account handling.
- Preserve the latest approved ATO/paymentDescription inclusion and exclusion rules, including Release Authority exclusion.
- Do not introduce new exit categories or change existing business mappings.
- Do not use AccountSummary.reportingDate for historical snapshot filtering or source row ordering.
- Preserve existing historical account eligibility rules.

Review the existing implementation rather than reconstructing business rules from assumptions.

7. Validation requirements

Implement validation for:

- Snapshot coverage and outcome maturity.
- Account-snapshot grain and duplicate records.
- Row counts reconciled with the eligible feature population.
- Binary target values.
- Target class distribution and churn rate per snapshot and horizon.
- Cumulative target consistency: target_churn_1m <= target_churn_2m <= target_churn_3m for fully observable records.
- No overlap between ML development and QA snapshots.
- No future outcome information introduced into input features.
- Preservation of all 92 revised features.
- Correct treatment of incomplete outcome coverage.

Ensure all target and outcome-derived columns are identified as non-feature columns for future model training.

8. Serverless compatibility and performance

The ground truth generation will run on Databricks Serverless compute.

- Prefer native PySpark DataFrame and Spark SQL operations.
- Avoid unsupported APIs and unnecessary dependencies.
- Avoid repeated scans of large source tables wherever possible.
- Reuse qualifying churn event calculations across all three horizons.
- Support safe restart or resume without duplicate records.

9. Implementation scope

Review and update the relevant existing modules, primarily:

- "ml_mscs_mrt_config.py"
- "ml_mscs_mrt_target_labels.py"
- "ml_mscs_mrt_historical_snapshots.py", only if necessary.
- Relevant validation modules, metadata and tests.

Reuse existing functionality rather than creating duplicate pipelines.

Do not:

- Regenerate historical features.
- Overwrite existing six-month ground truth tables.
- Rename scripts.
- Implement temporal splitting or cross-validation yet.
- Train or score models.
- Modify Power BI or fact table logic.
- Install unnecessary local dependencies.
- Execute full historical ground truth generation automatically.

10. Deliverables

Complete the code implementation and lightweight static/unit checks.

Provide:

- Summary of modified files.
- New configuration parameters.
- Exact Databricks Serverless code for a non-persisting single-snapshot smoke test.
- Exact execution code for generating both ground truth tables.
- Post-generation validation SQL.
- Any unresolved business rules, data coverage or runtime compatibility issues.

Keep the implementation focused and avoid unrelated refactoring.
