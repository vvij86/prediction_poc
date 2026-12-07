Follow ".github/copilot-instructions.md".

Update the historical dataset configuration based on the latest business requirement:

- HISTORICAL_SOURCE_START_DATE = 2023-04-01
- TRAINING_SNAPSHOT_START_DATE = 2024-04-30

Ensure historical feature generation and modelling snapshot selection respect the revised dates.

Preserve all 92 feature definitions, existing contribution baseline completeness checks and NULL-handling logic. Do not shorten the existing contribution comparison windows or treat incomplete historical coverage as zero.

Preserve valid point-in-time attributes such as account tenure, insurance and third-party authority. Do not blindly exclude older effective or join dates.

Preserve:

- Existing account population and eligibility rules.
- One row per account_id and as_of_date.
- Business-aligned monthly FUM calculation.
- Existing 3-month and 6-month churn classification rules.
- exitDateRecorded logic and ATO payment filtering.
- fundJoinDate-based eligibility.
- All existing point-in-time and leakage prevention rules.

Do not use AccountSummary.reportingDate for historical filtering or source row ordering. FundJoinDate alone does not establish historical validity of mutable attributes.

Keep the changes minimal. Reuse the existing pipelines.

Provide Databricks notebook execution code to regenerate all 92 features for the 28 monthly snapshots from 2024-04-30 to 2026-07-31 into a new persistent table named member_retention_features_apr2024.

Do not execute pipelines, overwrite existing tables, rename tables or delete data.

Summarize the modified files and expected impact.
