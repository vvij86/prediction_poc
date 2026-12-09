Follow ".github/copilot-instructions.md".

Logistic Regression and Decision Tree preliminary models have been successfully trained, evaluated, logged in MLflow and persisted in the common model evaluation results table.

Implement XGBoost as our third preliminary model.

1. Implementation

Create a reusable module:

"ml_mscs_mrt_xgboost_model.py"

Review the existing modules:

- "ml_mscs_mrt_baseline_model.py"
- "ml_mscs_mrt_decision_tree_model.py"

Reuse the existing evaluation framework, dataset preparation, feature selection, preprocessing, timing instrumentation, MLflow tracking and Delta persistence functions wherever applicable.

Use distributed "xgboost.spark.SparkXGBClassifier" on the existing Databricks ML Runtime cluster.

Verify compatibility with the installed XGBoost version and cluster access mode.

Do not convert the full dataset to Pandas or collect training records to the driver.

Do not install or upgrade cluster libraries automatically.

2. Dataset configuration

Use the same datasets as Logistic Regression and Decision Tree.

Ground truth:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024

Temporal split:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024

Expected details:

- Training records: 4,025,872.
- Validation records: 878,069.
- Reserved test records: 842,259.
- Training snapshots: 5.
- Validation snapshots: 1.
- Configured temporal split: 70:15:15.
- Prediction horizon: 6 months.
- Target column: target_churn.

Use TRAIN for model fitting and VALIDATION for evaluation.

Exclude TEST and EXCLUDED records from model development.

Do not introduce random splitting or early stopping using the existing validation dataset for this preliminary experiment.

3. Feature handling

Reuse the exact eligible feature list from the latest successful Logistic Regression and Decision Tree experiments.

Currently, both models report 72 included historical features, 19 excluded historical features and 521 transformed feature dimensions.

Derive and verify actual feature counts dynamically. Do not hardcode these counts.

Preserve existing exclusions:

- AccountEngagementWeb features currently unavailable.
- Six contribution comparison features with insufficient historical coverage.
- Redundant FUM feature.
- Completely NULL training features.
- Identifiers, PII, target metadata and leakage-prone columns.

Fit preprocessing on TRAIN only.

Preserve existing missing-value semantics. Ensure genuine zero values are not incorrectly treated as missing by XGBoost.

Capture included and excluded feature names, counts and exclusion reasons.

Log any model-specific preprocessing differences.

4. XGBoost configuration

Use a fixed preliminary configuration:

- objective = binary:logistic
- n_estimators = 100
- max_depth = 6
- learning_rate = 0.1
- subsample = 0.8
- colsample_bytree = 0.8
- tree_method = hist
- random_state = 42
- classification_threshold = 0.5

Use CPU-based distributed training.

Configure num_workers based on available cluster resources and supported concurrent Spark task capacity. Make it configurable.

Reuse the existing TRAIN-derived class weights through the supported weight_col parameter.

Do not apply scale_pos_weight in addition to existing class weights, to avoid double weighting.

Capture all actual hyperparameters.

Do not perform hyperparameter tuning, cross-validation or threshold optimization at this stage.

5. Execution timings

Reuse the existing timing instrumentation.

Capture:

- Actual training time.
- Validation prediction and metric calculation time.
- Total end-to-end execution time.

Capture seconds and minutes using the same timing boundaries as the existing models.

Account for Spark lazy execution.

6. Evaluation metrics

Capture the following using VALIDATION data only:

- ROC-AUC.
- PR-AUC.
- Accuracy.
- Precision.
- Recall.
- F1 score.
- True positives.
- True negatives.
- False positives.
- False negatives.
- False positive rate.
- False negative rate.
- Lift at top 10%.
- Churn capture rate at top 10%.

Calculate false negative rate as FN / (FN + TP), with appropriate denominator protection.

False negatives and recall are important for our member retention use case because missed churn accounts represent potential missed retention opportunities.

Preserve the existing evaluation methodology, including unweighted validation metrics and consistent top-decile ranking.

Use deterministic tie-breaking for top-decile evaluation, consistent with the existing models.

Capture XGBoost feature importance and map it to the original feature names where possible.

Do not represent class-weighted model scores as calibrated churn probabilities.

7. MLflow and persistent evaluation results

Reuse the existing MLflow and persistence mechanisms.

Log:

- Dataset details and source table versions.
- Model hyperparameters.
- Feature inclusion and exclusion details.
- Execution timings.
- All evaluation metrics.
- Feature importance.
- Fitted preprocessing and trained XGBoost model.
- Cluster and library configuration.
- MLflow run ID and experiment ID.

Ensure the logged model can be loaded for future distributed scoring.

Persist one row per successful experiment into:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Set:

- model_name = XGBoost
- algorithm = xgboost
- experiment_type = baseline_preliminary

Reuse the existing table schema.

If false negative rate is not present in the existing schema, derive it in the comparison report rather than introducing an unnecessary schema change.

Preserve previous Logistic Regression and Decision Tree results.

Ensure persistence is idempotent using MLflow run ID.

Ensure the existing consolidated comparison report displays XGBoost alongside the previous models.

Do not create a separate evaluation table.

Do not register or promote the model as Champion.

8. Mandatory safeguards

Preserve:

- One row per account_id and as_of_date.
- Existing historical feature definitions.
- Business-aligned monthly FUM logic.
- Existing churn rules and exitDateRecorded logic.
- Existing temporal split assignments.
- Existing account eligibility rules.
- Existing point-in-time and leakage prevention safeguards.
- fundJoinDate <= as_of_date eligibility.

Do not use AccountSummary.reportingDate for historical filtering or source row ordering.

FundJoinDate alone does not establish historical validity of mutable attributes.

Do not modify, regenerate, overwrite or delete existing historical feature, ground truth or temporal split tables.

Keep TEST untouched.

Do not change existing Logistic Regression or Decision Tree training behaviour.

9. Expected deliverables

- Reusable XGBoost training module.
- Runtime compatibility and dependency pre-check notebook code.
- Exact Databricks notebook execution code.
- Reuse of existing evaluation framework.
- MLflow tracking and Delta persistence.
- Summary of modified files.
- Focused unit tests.

Do not install pytest or troubleshoot local test environment dependencies. Report any unexecuted tests.

Keep the implementation minimal and reusable.

Do not implement Random Forest or LightGBM at this stage.

Do not execute model training automatically.
