Follow ".github/copilot-instructions.md" strictly.

Implement a reusable ML scoring, independent TEST evaluation and Power BI sample output generation module:

"ml_mscs_mrt_model_scoring.py"

Our preliminary model experimentation and full-volume XGBoost hyperparameter tuning have completed successfully. The immediate objective is to generate an actual ML prediction output table for Power BI integration.

1. Selected trained model

Reuse the successful full-volume tuned XGBoost candidate:

"recall_focus_deeper_ensemble"

Selected hyperparameters:

- n_estimators = 180
- max_depth = 8
- learning_rate = 0.07
- reg_alpha = 0.05
- reg_lambda = 0.8
- min_child_weight = 1.0
- gamma = 0.0
- subsample = 0.8
- colsample_bytree = 0.8
- random_state = 42

Validation results:

- ROC-AUC: 0.7746
- PR-AUC: 0.1887
- Lift at top 10%: approximately 2.63

Use the corresponding successful full-volume MLflow run identified by Genie, not a smoke test run.

Verify and pin the exact MLflow run ID and pipeline_model artifact URI.

Load the complete fitted pipeline using "mlflow.spark.load_model()".

Reuse all fitted preprocessing stages and the trained XGBoost classifier.

Do not retrain, refit, tune or register/promote the model.

2. Independent TEST evaluation and scoring

Reuse the exact ground truth and temporal split tables used during model training.

- Ground truth Delta version: 20
- Temporal split Delta version: 0
- Reserved TEST records: 842,259
- TEST snapshot date: 2025-10-31
- Prediction horizon: 6 calendar months
- Feature lookback: trailing 12 months with existing recent 90-day windows

Resolve the exact table names from the existing training configuration.

Join ground truth and temporal split using account_id and as_of_date.

Score only the TEST population using the saved fitted pipeline.

Use classification threshold 0.50 as the frozen provisional threshold for independent binary classification evaluation. Explicitly record that this overrides the tuning module's selected threshold of 0.30.

Calculate and log:

- ROC-AUC and PR-AUC
- Accuracy, precision, recall and F1
- TP, TN, FP and FN
- False negative rate and false positive rate
- Lift at top 10%
- Churn capture at top 10%
- Predicted churn percentage
- Scoring execution time and record counts

Do not use TEST results for model selection, hyperparameter tuning, threshold optimization or risk band adjustment.

Exclude target and outcome attributes from model inputs.

3. Risk bands — mandatory FRS definitions

Use the following existing FRS definitions without introducing additional risk bands:

- High: churn probability >= 0.70
- Medium: churn probability >= 0.40 and below 0.70
- Low: churn probability below 0.40

Use the exact output strings High, Medium and Low.

Keep these thresholds configurable, with the above values as defaults.

Use the full-precision model score for classification, ranking and evaluation before rounding for STM persistence.

Do not confuse the binary classification threshold of 0.50 with the FRS risk band thresholds.

The churn probability scale must be between 0 and 1.

Since the model uses class weighting and has not been calibrated, document that these values are uncalibrated model risk scores rather than calibrated real-world churn probabilities.

4. Retention category

Use the following provisional configurable mapping for Power BI sample integration:

- High → At-Risk
- Medium → Monitor
- Low → Stable

Document that this mapping is subject to business confirmation.

Do not introduce additional retention categories without defined business rules.

5. Account-level churn driver generation

Generate actual account-level SHAP contributions using the fitted XGBoost booster.

Use distributed bounded-batch processing compatible with the existing Databricks runtime.

Requirements:

- Reuse the fitted preprocessing pipeline and exact transformed feature ordering.
- Retrieve the fitted booster using the supported runtime API.
- Map one-hot encoded, imputed and missing-indicator feature contributions back to their original business features.
- Aggregate contributions belonging to the same business feature or approved business signal.
- Rank eligible positive SHAP contributions in descending order.
- Primary churn driver: highest positive eligible contribution.
- Additional churn drivers: next five positive eligible contributions.
- Return fewer than five additional drivers when insufficient positive contributions exist.
- Return NULL if no eligible positive driver exists.
- Do not fabricate churn drivers.
- Do not duplicate the primary driver in additional drivers.
- Use deterministic ordering for tied contributions.
- Store additional churn drivers as a configurable delimited string, defaulting to semicolon-separated values.

Use business-friendly driver descriptions consistent with the FRS and existing feature documentation.

Examples include:

- External rollover activity
- Partial withdrawal activity
- Reduced contribution activity
- Contribution cessation
- Member age
- Account balance
- Account tenure
- Campaign activity
- Helpline engagement
- Investment switching activity
- Website engagement

These are illustrative descriptions only. Include a driver only when supported by an actual model input and its account-level contribution.

Do not include unavailable or excluded features as churn drivers.

Do not use global feature importance as account-level explanations.

Treat churn drivers as model-associated risk factors, not confirmed causes of churn.

Validate SHAP additivity against the actual XGBoost raw margin and verify that booster predictions match the fitted Spark pipeline predictions on the smoke-test sample.

6. Exact STM output schema

The final normalized target defined in STM is:

"mer_wealth_normalized.mscs_mrt_fact_churnmodeloutput"

For this preliminary delivery, create a separate persistent DEV Delta sample table:

"mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output_sample"

Do not write into the actual normalized target table.

Implement exactly these 15 columns in the specified order:

Column| Data type| Nullable
accountID| INT| No
monthkey| INT| No
fundID| INT| No
membernumber| INT| No
fundjoindate| DATE| Yes
model_version| STRING| No
ML Scoring Date| DATE| Yes
churn_probability| DECIMAL(9,2)| Yes
risk_band| STRING| Yes
primary_churn_driver| STRING| Yes
additional_churn_drivers| STRING| Yes
retention_category| STRING| Yes
current_account_fum_amount| DECIMAL(16,2)| Yes
audit_load_timestamp| TIMESTAMP| No
audit_run_id| STRING| No

STM composite primary key:

accountID + monthkey + membernumber + model_version

Additionally, preserve our ML grain of one row per account_id and as_of_date for the selected model version.

Validate both uniqueness constraints.

Do not add age_years, actual churn labels, prediction flags or other columns to the final STM sample table.

7. STM column mapping rules

- accountID: map from account_id and verify compatibility with mscs_mrt_dim_account.accountid.
- monthkey: derive from the historical snapshot month, not the current execution month. Verify the actual monthkey convention against the existing date/month dimension. Do not assume YYYYMM without verification.
- fundID: map from fund_id and verify compatibility with mscs_mrt_dim_fund.fundID.
- membernumber: STM explicitly specifies AccountSummary.memberNumber as the source. Trace existing member_number_ref mappings and reuse them where appropriate. Do not assume member_id or customer_id equals membernumber.
- fundjoindate: map from fund_join_date.
- model_version: use a stable configurable preliminary model version identifier linked to the exact selected MLflow run. Do not imply that an unregistered model has a Unity Catalog registered version.
- ML Scoring Date: actual date the model processes the account and generates predictions.
- churn_probability: class-1 model score between 0 and 1, persisted as DECIMAL(9,2).
- risk_band: FRS-defined High, Medium or Low.
- primary_churn_driver: highest positive eligible account-level SHAP contribution.
- additional_churn_drivers: up to five secondary positive drivers.
- retention_category: provisional configurable mapping.
- current_account_fum_amount: reuse the existing corrected monthly FUM feature.
- audit_load_timestamp: current load timestamp.
- audit_run_id: actual Databricks job run ID when executed through a job. For interactive execution, use an explicitly identified unique interactive run ID and document this deviation from STM.

Verify identifier mappings and integer conversions, including overflow, NULL values and ambiguous source matches.

Prevent duplicate records from enrichment joins.

If mandatory identifiers cannot be mapped reliably, report the issue and block final sample persistence. Do not silently invent identifiers or drop affected accounts.

The existing TEST snapshot contains approximately 34.5% missing FUM values. Preserve these NULLs. Do not replace them with zero, carry forward older valuations or exclude accounts solely because FUM is missing.

The STM requires DECIMAL(9,2), although FRS examples show four decimal places. Follow STM for persistence and preserve full precision internally. Report any risk band boundary inconsistencies caused by rounding.

8. Historical and data integrity constraints

- Maintain one row per account_id and as_of_date.
- Do not use AccountSummary.reportingDate for historical as_of_date filtering or source row ordering.
- Preserve fundJoinDate <= as_of_date eligibility.
- FundJoinDate alone does not establish historical validity of mutable source attributes.
- Do not introduce future information, outcome leakage or raw PII.
- Preserve existing feature values and missing-value semantics.
- Reuse existing corrected monthly FUM logic.
- Do not introduce new DOB dependencies.
- Do not modify existing feature engineering, ground truth, temporal split, training or tuning modules and tables unless an essential compatibility issue is identified and explicitly reported.
- Do not implement unrelated pending behavioural features in this task.

9. Runtime compatibility — mandatory

Current Databricks environment:

- Databricks ML Runtime 18 LTS
- Spark/PySpark 4.1.0
- Scala 2.13
- XGBoost 3.1.1
- Worker: r5.xlarge, 32 GB memory, 4 cores
- Driver: m5d.large, 8 GB memory

Strictly verify runtime compatibility for all APIs used.

Explicitly verify:

- Estimator versus fitted-model APIs.
- Properties versus callable methods.
- API return values and in-place modification behaviour.
- MLflow Spark model loading.
- Probability vector extraction.
- XGBoost booster serialization and distributed prediction.
- SHAP output dimensions, transformed feature mapping and raw-margin additivity.
- Runtime-compatible model metadata extraction.

Do not assume APIs return the same object or that properties are methods.

Avoid the compatibility errors previously encountered in Random Forest and XGBoost.

Do not install additional dependencies locally or on the cluster.

Do not collect the full dataset or SHAP matrix to the driver.

Avoid unnecessary dense vector conversions and caching. Use bounded distributed batches, deterministic sampling and cache cleanup in finally blocks.

Do not run multiple heavy scoring or explanation operations concurrently.

10. Lightweight end-to-end smoke test

Implement a separate smoke test using approximately 1,000 deterministic VALIDATION records.

Do not access TEST records during technical smoke testing.

The smoke test must cover:

- Runtime compatibility.
- Saved model loading.
- Fitted preprocessing.
- Prediction and probability extraction.
- Account-level SHAP calculations.
- SHAP additivity and prediction parity.
- Business-friendly driver mapping.
- Primary and five additional driver generation.
- Risk bands and retention category mapping.
- STM data types and column mapping.
- Mandatory identifier validation.
- MLflow logging.
- Isolated Delta table persistence.
- Cache cleanup.

Use a separate smoke-test output table and clearly tagged MLflow runs.

Do not overwrite the final sample table during smoke testing.

Keep the smoke test lightweight. Do not repeat model training or run all candidate models.

Block full TEST execution until the end-to-end smoke test passes.

11. Full TEST evaluation and Power BI sample generation

After successful smoke testing:

- Load the frozen tuned model.
- Score all 842,259 reserved TEST records.
- Calculate independent TEST evaluation metrics on the complete population.
- Select 1,000 deterministic sample records across available High, Medium and Low risk bands, without using actual churn labels for sample selection.
- Make sample size configurable.
- Include different funds where reasonably possible.
- Compute account-level SHAP explanations only for the selected sample records initially, to minimize execution time and memory consumption.
- Make full-population SHAP generation an optional configuration, disabled by default.
- Persist the 1,000 sample records to the specified DEV Delta sample table.
- Ensure repeat execution does not create duplicate records.
- Do not overwrite unrelated model versions or snapshot partitions.
- Log exact model lineage, source table versions, prediction horizon, thresholds, mapping rules and execution metadata in MLflow.

Validate the final sample for:

- Exactly 15 STM columns.
- Expected data types and nullability.
- Unique composite primary keys.
- Correct account-level grain.
- Valid scores between 0 and 1.
- Correct FRS risk bands.
- Maximum five additional churn drivers.
- No duplicate churn drivers.
- Preserved FUM NULL values.
- No raw PII or target leakage.

12. Deliverables

Create the reusable Python scoring module:

"ml_mscs_mrt_model_scoring.py"

Provide separate plain Python execution cells for a new Databricks notebook:

"ML_Model_Scoring"

Suggested notebook execution sequence:

Cell 1: Imports and module reload.
Cell 2: Runtime compatibility and model configuration.
Cell 3: Lightweight end-to-end scoring smoke test.
Cell 4: Display smoke-test results.
Cell 5: Full TEST scoring configuration.
Cell 6: Independent TEST scoring and evaluation.
Cell 7: Display TEST evaluation metrics.
Cell 8: Generate 1,000 sample records and account-level churn drivers, and persist STM output.
Cell 9: Display the persisted Power BI sample table and validation summary.

Reuse existing project utilities wherever possible instead of duplicating implementation.

Perform static validation and provide a concise summary of changes, compatibility checks, assumptions and unresolved mappings.

Do not automatically execute training, TEST scoring or persistent table creation from VS Code.

Provide exact Databricks execution cells as plain Python code, not notebook JSON.
