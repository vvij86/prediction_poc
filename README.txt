Implement the AccountEngagementWeb behavioural features in the existing Member Retention Analytics ML pipeline.

Follow ".github/copilot-instructions.md" and the existing project architecture.

1. Source and feature definitions

- Use the attached "AccountEngagementWeb_Reviewed_Features.sql" as the reference for feature definitions, request types, filtering conditions and calculations.
- Business sign-off is pending, but Sai has approved proceeding with development using the temporary source table.
- Use "mer_wealth_dev.mer_wealth_landing_edge.accountengagementweb_ML_test" as the temporary source.
- Make the source table configurable so that we can switch to the actual AccountEngagementWeb table later without changing feature logic.
- Do not introduce additional features beyond the attached SQL.
- Do not access or use the "requestParameters" column.

2. Implementation

Review and update the relevant existing modules, including:

- "ml_mscs_mrt_web_engagement_features.py"
- "ml_mscs_mrt_config.py"
- "ml_mscs_mrt_consolidated_features.py"
- Relevant feature validation and historical coverage modules.

Reuse the existing implementation wherever possible. Do not create duplicate modules.

3. Historical snapshot and leakage rules

- Maintain one row per account_id per as_of_date.
- Use the existing monthly snapshot and feature lookback conventions.
- Include only web activities occurring on or before the snapshot date.
- Parse requestDate safely using the source date format.
- Do not use AccountSummary.reportingDate for historical snapshot filtering or source row ordering.
- Preserve the existing historical account eligibility rules.
- Ensure all recency calculations are relative to as_of_date.

4. Temporary data limitations

The temporary source contains approximately 100,000 records with one record per account and does not represent complete web activity history.

- Preserve NULL values where source coverage is unknown or incomplete.
- Do not incorrectly interpret missing activity as confirmed zero activity.
- Clearly distinguish temporary development data from production-ready features.
- Do not use this temporary dataset for final model performance assessment.

5. Validation

- Validate feature names and calculations against the attached SQL.
- Check date parsing, duplicate records, NULL handling, snapshot boundaries and temporal leakage.
- Ensure consolidated feature integration does not increase the account-snapshot row count.
- Add appropriate lightweight tests and update relevant feature metadata.
- Check compatibility with the existing Databricks runtime.
- Prepare a lightweight single-snapshot smoke test before full historical execution.

6. Scope restrictions

- Do not modify existing churn target rules.
- Do not change prediction horizons, temporal splits, cross-validation or QA holdout logic yet.
- Do not initiate model training or scoring.
- Do not rename existing scripts in this implementation.
- Do not overwrite existing historical feature tables during smoke testing.
- Do not install unnecessary dependencies.

After implementation, provide a concise summary of modified files, implemented features, source configuration, validation checks and the steps required to execute the smoke test in Databricks.
