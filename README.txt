Follow ".github/copilot-instructions.md".

Proceed with the full multi-horizon ground truth implementation for the DEV environment using the currently implemented business rules and available source data.

Support controlled DEV execution while explicitly documenting outstanding verification requirements and preserving production and QA approval controls. Ensure the datasets can be regenerated if business rules or source data change.

Completed validation

The Databricks single-snapshot smoke test and reconciliation validation passed successfully:

- Snapshot: 2025-11-30
- Source and output records: 846,860
- Feature columns: 92
- 1m churn count: 3,815
- 2m churn count: 7,872
- 3m churn count: 12,073
- Zero duplicate accounts, null account IDs, missing or unexpected keys, invalid labels and target monotonicity violations.

Implementation requirements

1. Enable explicitly authorized full DEV ground truth generation while accurately recording outstanding verification requirements. Do not falsely mark pending confirmations as verified.
2. Reuse the existing "member_retention_features_v2" dataset. Do not regenerate features.
3. Generate three cumulative target columns:
   - "target_churn_1m"
   - "target_churn_2m"
   - "target_churn_3m"
4. Use calendar-month outcome windows rather than fixed-day durations.
5. Generate 20 monthly ML development snapshots from 2024-04-30 through 2025-11-30.
6. Support separate generation of the two reserved QA snapshots, subject to explicit QA authorization:
   - 2025-12-31
   - 2026-01-31
7. Use the existing planned destination tables:
   - "member_retention_ground_truth_1m_2m_3m"
   - "member_retention_qa_ground_truth_1m_2m_3m"
8. Do not create additional provisional, intermediate or staging tables.
9. Prevent reserved QA snapshots from being used for model training, validation, hyperparameter tuning or internal testing.
10. Document historical outcome-window overlap and preserve QA access and publication controls.
11. Preserve all existing churn classification rules, including:
    - Exact Release Authority rollover exclusion.
    - Approved ATO exceptions.
    - Existing AccountSummary exit logic.
    - Internal transfer exclusion.
    - Deceased account exclusion.
    - Partial withdrawal and zero-amount payment rules.
12. Preserve existing six-month datasets, model evaluation records and trained models.
13. Retain resume-safe, idempotent persistence and one row per account_id and as_of_date.
14. Document the known Release Authority-driven closure limitation and outstanding source completeness confirmation through 2026-04-30.
15. Do not store actual customer identifiers or customer-specific examples in source code, comments or documentation.

Post-generation validation

Provide validation checks for:

- Expected snapshot counts and date ranges.
- Source-to-output row and key reconciliation in both directions.
- Duplicate account-snapshot keys.
- Null account IDs and target labels.
- Invalid binary target values.
- Target monotonicity: 1m ≤ 2m ≤ 3m.
- Correct outcome boundaries for every row, including null checks.
- Churn counts and rates by snapshot and horizon.
- Preservation of the existing 92-feature inventory.
- Matching development and QA schemas.
- Zero overlapping snapshot dates between development and QA datasets.

Deliverables

- Minimum necessary Python code changes.
- Exact runnable Databricks cells for full development ground truth generation.
- Separate execution cells for authorized QA ground truth generation.
- Post-generation SQL validation queries.
- Updated README.md containing complete execution instructions, assumptions and known limitations.
- Summary of modified files.

Constraints

- Do not regenerate features.
- Do not modify existing business rules.
- Do not execute full ground truth generation or model training from VS Code.
- Do not bypass production or QA approval controls.
- Do not install local dependencies.
- Avoid unnecessary terminal operations, additional frameworks and unrelated refactoring.
- Do not repeat the completed smoke test unless the target calculation logic has changed.

Keep the implementation simple, maintainable, reproducible and audit-friendly.
