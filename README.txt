Follow ".github/copilot-instructions.md".

Simplify the recently introduced multi-horizon ground truth verification controls.

The DEV ground truth generation has successfully completed with 20 snapshots and 16,937,837 records. Preserve the completed dataset and working generation logic.

Required changes

Remove the requirement to explicitly pass the following verification flags as True for authorized DEV development and functional QA ground truth generation:

- "outcome_coverage_verified"
- "churn_rules_verified"
- "qa_independence_confirmed"

These should be retained only as optional verification metadata, defaulting to False where confirmations are outstanding, rather than blocking authorized development and functional testing.

Remove redundant conditional checks and assertions that enforce these confirmations for DEV and functional QA execution.

Retain essential controls

- "generation_scope" to separate DEV and QA generation.
- "persist_output" to control table persistence.
- Explicit QA generation and table write authorization.
- QA snapshot isolation from training, validation, tuning and internal testing.
- Existing mandatory organizational and production approval controls.
- Account-snapshot uniqueness, resume-safe persistence and data quality validations.

Preserve existing functionality

- All existing churn classification rules, including Release Authority exclusion.
- The successfully generated 20-snapshot DEV ground truth dataset.
- The existing features_v2 dataset.
- The two reserved QA snapshots: 2025-12-31 and 2026-01-31.
- Existing six-month datasets, models and workflows.
- Backward compatibility with the successfully executed DEV generation cell.

Document outstanding source completeness, business-rule clarification and historical outcome overlap in README.md. Do not mark unverified data as formally approved or publication-eligible.

Deliverables

- Simplified implementation with minimum necessary changes.
- Updated README.md execution instructions.
- Exact runnable Databricks QA ground truth generation cell.
- QA post-generation validation SQL.
- Concise summary of removed and retained controls.

Do not introduce replacement guards, additional tables, frameworks or configuration layers.

Do not regenerate the DEV dataset, modify churn calculation logic, execute pipelines, install dependencies or perform unnecessary refactoring.

Keep the implementation simple and maintainable.
