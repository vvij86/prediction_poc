Follow the existing guidelines in ".github/copilot-instructions.md".

Review the existing implementation in "ml_mscs_mrt_temporal_split.py", "ml_mscs_mrt_config.py" and "temporal_split_validation.sql", and update the temporal split implementation based on the revised ground truth dataset.

Current dataset:

- DEV: 20 monthly snapshots from April 2024 to November 2025.
- Reserved QA: December 2025 and January 2026, stored separately.
- 92 existing features.
- Three cumulative binary targets: "target_churn_1m", "target_churn_2m" and "target_churn_3m".

Fixed temporal split:

- TRAIN: April 2024 – January 2025.
- GAP: February – April 2025.
- VALIDATION: May – June 2025.
- GAP: July – September 2025.
- TEST: October – November 2025.

Requirements:

1. Use "as_of_date" for chronological dataset splitting. Do not perform random splitting.
2. Maintain the common three-month temporal separation gap for all three prediction horizons.
3. Retain all three target columns in the prepared datasets.
4. Ensure no target columns, future outcome information or leakage-related fields are included in the model input features.
5. Exclude gap snapshots and reserved QA snapshots from training, validation and internal testing.
6. Preserve the original ground truth dataset without modifying or deleting records.
7. Reuse existing configurations, naming conventions and persistence patterns wherever applicable.
8. Produce validation checks covering:
   - Snapshot dates and counts per split.
   - Account-snapshot row counts and actual split percentages.
   - Churn and non-churn counts and churn rates for each target.
   - Duplicate account ID and snapshot date combinations.
   - Temporal leakage and outcome-window maturity checks.
   - Target consistency: 1M ≤ 2M ≤ 3M.
   - Null or invalid target values.
   - QA snapshot exclusion.
9. Update the existing temporal split validation SQL accordingly.
10. Keep the implementation configurable and rerunnable.

Do not implement expanding-window cross-validation, model training or scoring at this stage. Do not modify feature engineering or ground truth business logic.

Perform static and syntax checks only. Do not install local dependencies or execute Databricks workloads.

Provide a summary of changes, output table names, expected snapshot counts and execution steps in Databricks.
