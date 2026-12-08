Follow ".github/copilot-instructions.md".

Implement the preliminary Logistic Regression baseline model based on your previous repository review and recommended approach.

Create a reusable Python module:

ml_mscs_mrt_baseline_model.py

Input tables:

Ground truth:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024

Temporal split:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024

Implementation requirements:

1. Use distributed PySpark ML LogisticRegression on Databricks ML Runtime. Do not convert the full dataset to Pandas.

2. Join ground truth and temporal split using account_id and as_of_date. Enforce account-snapshot uniqueness.

3. Use only TRAIN and VALIDATION records. Keep TEST and EXCLUDED records out of model development.

4. Use an explicit feature allowlist based on reviewed feature definitions. Exclude identifiers, outcome metadata, target columns, split metadata, PII and leakage-prone features.

5. Exclude all completely NULL training features, including unavailable web engagement features and the six contribution baseline-comparison features where applicable.

6. Avoid redundant FUM inputs. Retain only one of current_account_fum_amount and total_investment_value_asof as a model input.

7. Fit numerical imputation, categorical encoding and all preprocessing on TRAIN only. Preserve missing-value semantics and handle unseen validation categories.

8. Calculate class weights using TRAIN records only.

9. Train a single Logistic Regression model without hyperparameter tuning or cross-validation.

10. Capture the following validation metrics:

- ROC-AUC
- PR-AUC
- Precision
- Recall
- F1 score
- Accuracy
- Confusion matrix (TP, TN, FP, FN)
- Lift at top 10%
- Churn capture rate at top 10%

Use a fixed classification threshold of 0.5 for initial classification metrics and log it explicitly.

11. Log metrics, parameters, dataset counts, feature lists, excluded features, preprocessing configuration and the fitted pipeline model in MLflow.

12. Clearly mark the experiment as preliminary baseline model development. Weighted model scores must not be presented as calibrated churn probabilities.

13. Do not register or promote the model as Champion.

14. Preserve existing feature engineering, churn rules, account eligibility, FUM logic and point-in-time safeguards. Do not use AccountSummary.reportingDate for historical filtering or source row ordering. Preserve fundJoinDate-based eligibility. FundJoinDate alone does not establish historical validity of mutable attributes.

15. Do not modify, overwrite or delete existing persistent tables or unrelated modules.

Provide a reusable training function and exact Databricks notebook execution code.

Keep the implementation minimal and modular. Do not execute model training automatically.
