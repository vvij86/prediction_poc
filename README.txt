Follow ".github/copilot-instructions.md".

Business has confirmed that reliable historical source data starts from 01-Apr-2023 and modelling snapshots should start from 30-Apr-2024.

Current datasets:

- Historical features: Apr 2023 to Jul 2026 (40 snapshots).
- 3-month and 6-month ground truth: Apr 2023 to Oct 2025 (31 snapshots each).
- Feature lookback: 12 months.
- Total features: 92.
- Primary prediction horizon: 6 calendar months.

My understanding is that the 30-Apr-2024 snapshot uses a 12-month lookback from 01-May-2023 to 30-Apr-2024, which falls entirely within the business-approved source period.

Review the existing code and confirm:

1. Whether the above lookback calculation is correct.
2. Whether any of the 92 features for snapshots from April 2024 onwards use source data before 01-Apr-2023, including lifetime and cumulative features.
3. Whether changing the historical source start date from 01-May-2022 to 01-Apr-2023 affects feature values, historical observability, NULL handling, account eligibility or churn labels for the retained snapshots.
4. Whether we can reuse the existing historical feature and ground truth tables by restricting modelling snapshots to as_of_date >= '2024-04-30'.
5. Whether only the temporal split and cross-validation assignments need to be regenerated.
6. Whether QA can validate the existing ground truth dataset by applying the revised snapshot date filter.

Preserve:

- One row per account_id and as_of_date.
- Existing business churn rules and exitDateRecorded logic.
- Business-aligned FUM calculation.
- Existing point-in-time and leakage prevention rules.
- fundJoinDate-based historical eligibility.
- Do not use AccountSummary.reportingDate for historical filtering or source row ordering.
- FundJoinDate alone does not establish historical validity of mutable attributes.

Provide a concise impact assessment with relevant code references and a clear conclusion on whether regeneration is necessary.

Do not modify any files, configuration, persistent tables or execute pipelines. Review only.
