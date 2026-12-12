Follow .github/copilot-instructions.md.

Proceed with implementation based on your previous analysis and the exact 72 trained input features retrieved from Databricks, which I am providing below.

OBJECTIVE

Retain all 72 model input features for prediction, but introduce configurable behavioural-only churn driver presentation and distributed full-population SHAP generation for Power BI.

1. FEATURE CLASSIFICATION AND MAPPING

Create a centralized explicit feature registry covering all 72 original model input features.

For each feature define:
- Technical feature name
- Feature category
- Business-friendly driver label
- Behavioural driver eligibility

Classify features based on actual source and derivation, not substring matching.

Include genuine historical financial behaviours such as contribution activity, contribution changes, partial rollover amounts, withdrawal activity and investment switching.

Do not exclude a feature merely because it represents a financial amount.

Correct misleading mappings. For example, contribution inquiries derived from helpline interactions must not be classified as actual contribution transactions.

Exclude static account profile attributes from behavioural driver eligibility, including member_source, benefit_class, age, tenure, database_code, static insurance coverage and static authority flags.

Conservatively exclude ambiguous features from behavioural driver presentation until business confirmation.

Do not remove any features from the trained model.

2. CONFIGURATION

Introduce the following configurable settings:

behavioural_drivers_only: bool = True
shap_enabled_for_full_population: bool = True
shap_max_batch_rows: int = 512
shap_num_partitions: int = 64

True:
Display only eligible positive behavioural SHAP drivers.

False:
Restore existing all-feature driver eligibility and ranking behaviour.

Apply the behavioural eligibility filter at original-feature level before grouping and ranking, ensuring non-behavioural contributions cannot influence behavioural driver rankings.

3. CHURN DRIVER PRESENTATION

Generate:
- One primary churn driver
- Up to five additional churn drivers

Use consistent business-friendly labels suitable for Power BI grouping, filtering and aggregation.

Do not append individual feature values to driver names.

Preserve positive SHAP contribution ranking, deterministic ordering and unique driver labels.

Return NULL when no eligible positive contributor exists.

Do not manufacture behavioural reasons or imply causation.

Retain the ability to inspect complete model SHAP explanations internally.

4. FULL-POPULATION SHAP

Extend the current sample-oriented implementation to support all 842,259 TEST accounts.

Reuse the existing fitted pipeline and exact trained XGBoost booster.

Implement memory-safe distributed SHAP using bounded mapInPandas batches.

- Control Arrow batch size and SHAP chunk size.
- Avoid collecting complete datasets or SHAP matrices to driver memory.
- Avoid full-partition array accumulation.
- Avoid unnecessary global sorting.
- Control executor thread usage.
- Reuse the booster within each processing iterator.
- Emit compact driver results and parity diagnostics.
- Prevent repeated expensive SHAP computation across validation and persistence actions.
- Ensure proper cache cleanup and unpersist.

Current cluster:
DBR 18 LTS ML
Spark 4.1.0
XGBoost 3.1.1
One r5.xlarge worker, 32 GB RAM, 4 cores.
Driver: m5d.large, 8 GB RAM.

5. OUTPUT TABLE

Create a configurable full_output_table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output

Preserve the existing 1,000-record sample table.

Reuse existing STM shaping, data types, identifiers, audit fields and persistence logic.

Maintain exactly 15 STM columns.

Expected full output:
842259 unique account-level records
Snapshot date: 2025-10-31

Ensure reruns are idempotent and cannot produce duplicate records.

Keep normalized dimension FK validation deferred for this preliminary DEV delivery.

Do not write into normalized production tables.

6. MODEL LINEAGE AND HISTORICAL RULES

Use explicit MLflow run ID:
c8ffff15b62a42f18136e20f402de2ff

Model URI:
runs:/c8ffff15b62a42f18136e20f402de2ff/pipeline_model

Candidate:
recall_focus_deeper_ensemble

Ground truth version: 20
Temporal split version: 0
Classification threshold: 0.50

Preserve existing risk band rules and full-precision scoring.

Do not use AccountSummary.reportingDate for historical as_of_date filtering or source row ordering.

Preserve fundJoinDate eligibility and exitDateRecorded logic.

FundJoinDate alone does not establish historical validity of mutable attributes.

7. LIGHTWEIGHT SMOKE TEST

Provide one end-to-end smoke test using approximately 1000 VALIDATION accounts, exercising the same distributed SHAP path intended for full-population execution.

Verify:
- Runtime API compatibility
- Exact trained feature registry coverage
- Fitted pipeline and booster compatibility
- Prediction parity and SHAP additivity
- True/False flag behaviour
- Unchanged probability and risk bands
- Behavioural-only driver eligibility
- STM schema, uniqueness and persistence
- Memory-safe batch execution and elapsed time

Log the selected flag, mapping version, model lineage and execution settings.

Do not execute full-population scoring until the smoke test passes.

8. SCOPE RESTRICTIONS

Do not retrain or tune any model.
Do not change model features or preprocessing.
Do not modify historical datasets, ground truth or temporal splits.
Do not repeat separate full TEST evaluation unnecessarily.
Do not install unnecessary dependencies.
Preserve all previously resolved Genie runtime fixes.

Modify the scoring module and only necessary supporting files.

Provide a summary of changes, changed file names and exact Databricks notebook execution cells for the smoke test and full-population output generation.

EXACT 72 MODEL INPUT FEATURES:

[Paste the complete JSON feature list from Genie here]
