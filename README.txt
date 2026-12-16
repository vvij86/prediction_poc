Think of it as creating a Databricks automated job for historical ground truth dataset generation. I would explain the following six stages to Sai in chronological order.

### Ground truth generation — Job flow

Step 1 — Historical snapshot generation

`ml_mscs_mrt_historical_snapshots.py`

Generates historical month-end dates. Each date represents a point in time at which we want to understand member behaviour.

Step 2 — Base population preparation

`ml_mscs_mrt_base_population.py`

Identifies which accounts were eligible and active at each historical snapshot date.

Step 3 — Feature engineering

Derives historical member behaviour from individual source tables.

`ml_mscs_mrt_account_profile_features.py`

Member and account characteristics.

`ml_mscs_mrt_contribution_features.py`

How frequently and how much members contribute.

`ml_mscs_mrt_rollover_features.py`

Money transferred and partially withdrawn.

`ml_mscs_mrt_investment_features.py`

Investment holdings and switching behaviour.

`ml_mscs_mrt_investment_valuation.py`

Historical account FUM.

`ml_mscs_mrt_insurance_features.py`

Insurance coverage and related activity.

`ml_mscs_mrt_third_party_authority_features.py`

Adviser and third-party authority information.

`ml_mscs_mrt_campaign_features.py`

Member campaign interactions.

`ml_mscs_mrt_helpline_features.py`

Member inquiries and helpline interactions.

`ml_mscs_mrt_web_engagement_features.py`

Retirement planning, transfer intent and web investment switching activities.

Step 4 — Consolidate all features

`ml_mscs_mrt_consolidated_features.py`

Combines all individual features with the base population to create a single dataset containing one row per account per snapshot date.

Step 5 — Feature validation

`ml_mscs_mrt_feature_validation.py`

Validates the prepared feature dataset for duplicates, missing values and data consistency.

Step 6 — Ground truth generation

`ml_mscs_mrt_target_labels.py`

Looks at the next six months after each snapshot date and determines whether the account actually churned, based on the business-defined exit rules.

Qualifying churn

Target = 1

No qualifying churn with complete outcome coverage

Target = 0

Final historical ground truth dataset

Account details + historical features + actual churn label

### How to explain it orally to Sai

First, we generate historical month-end snapshots and identify the eligible accounts for each snapshot.

Then, we derive individual behavioural and account-level features from the source tables using historical data.

All these features are consolidated into a single account-level dataset and validated.

Finally, we look forward six months from each snapshot date to identify whether the account actually churned based on the agreed business rules. This becomes our ground truth dataset for model training.

Starting file: `ml_mscs_mrt_historical_snapshots.py`

Ending file: `ml_mscs_mrt_target_labels.py`

The temporal split and model training are subsequent activities and are not part of this ground truth generation flow.

This is the proposed logical job flow. During the actual job configuration, we should check which feature modules are internally invoked by the consolidated feature module, rather than creating unnecessary separate Databricks job tasks for every Python file.

