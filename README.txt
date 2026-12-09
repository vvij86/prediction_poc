Follow ".github/copilot-instructions.md".

The Logistic Regression baseline model has been successfully trained, and the automated model evaluation framework is working. Experiment timings, dataset details, feature inclusion/exclusion details and performance metrics are being logged in MLflow and persisted in a Delta table.

Implement Decision Tree as our second preliminary candidate model.

1. Implementation

Create a reusable module:

"ml_mscs_mrt_decision_tree_model.py"

Use distributed PySpark ML DecisionTreeClassifier on Databricks ML Runtime.

Review the existing "ml_mscs_mrt_baseline_model.py" and reuse its existing functionality wherever possible, particularly:

- Dataset preparation.
- Temporal split handling.
- Feature selection and exclusion.
- Class weight calculation.
- Evaluation metrics.
- Execution timing instrumentation.
- MLflow logging.
- Evaluation results persistence.

Avoid duplicating the entire Logistic Regression implementation. Reuse common functions and introduce minimal shared utilities only where necessary.

Do not break or change the existing Logistic Regression training behaviour.

2. Dataset configuration

Use the same datasets as the Logistic Regression baseline.

Ground truth:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024

Temporal split:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024

Expected dataset details:

- Training records: 4,025,872.
- Validation records: 878,069.
- Reserved test records: 842,259.
- Training snapshots: 5.
- Validation snapshots: 1.
- Configured temporal split: 70:15:15.
- Prediction horizon: 6 months.
- Target column: target_churn.

Use TRAIN for training and VALIDATION for evaluation. Keep TEST and EXCLUDED records out of model development.

Do not perform any additional random splitting.

3. Feature handling

Use the same eligible input feature list as the latest successful Logistic Regression baseline experiment for fair comparison.

Preserve existing feature inclusion and exclusion rules, including:

- AccountEngagementWeb features currently unavailable.
- Six contribution comparison features with insufficient historical coverage.
- Redundant FUM feature.
- Completely NULL training features.
- Identifiers, PII, outcome metadata and leakage-prone columns.

Use preprocessing appropriate for Decision Tree while preserving existing missing-value semantics.

Fit all preprocessing using TRAIN data only.

Capture and log any model-specific preprocessing differences.

Do not modify the underlying historical feature dataset.

4. Model training

- Use DecisionTreeClassifier.
- Use the same training-derived class weighting approach as Logistic Regression.
- Use a fixed, reasonable initial model configuration and reproducible random seed.
- Capture all actual hyperparameter values.
- Use a classification threshold of 0.5 with equivalent prediction logic.
- Do not perform hyperparameter tuning.
- Do not perform cross-validation.
- Do not perform threshold optimization.
- Do not convert the full dataset to Pandas.

5. Execution timing

Reuse the existing timing instrumentation and capture:

- Training time in seconds and minutes.
- Validation time in seconds and minutes.
- Total execution time in seconds and minutes.

Use the same timing boundaries as Logistic Regression and account for Spark lazy execution.

6. Evaluation metrics

Capture the same validation metrics as Logistic Regression:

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
- Lift at top 10%.
- Churn capture rate at top 10%.

Preserve the existing metric calculation methodology.

7. MLflow and persistent evaluation results

Reuse the existing MLflow tracking and evaluation persistence mechanisms.

Log the Decision Tree experiment, fitted pipeline, model parameters, dataset volumes, timing metrics, included/excluded features and performance metrics.

Persist one row per successful experiment into the existing table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Requirements:

- Use the existing evaluation table schema.
- Set model_name to 'Decision Tree'.
- Set algorithm to 'decision_tree'.
- Preserve existing Logistic Regression experiment records.
- Ensure idempotency using MLflow run ID.
- Do not overwrite the evaluation table.
- Do not create a separate evaluation results table.
- Do not register or promote the model as Champion.

Ensure the existing consolidated model comparison SQL automatically displays the Decision Tree results alongside Logistic Regression.

8. Mandatory safeguards

Preserve:

- Account-level grain: account_id + as_of_date.
- Existing historical feature definitions.
- Existing business-aligned FUM logic.
- Existing churn rules and exitDateRecorded logic.
- Existing temporal split assignments.
- Existing account eligibility rules.
- Existing point-in-time and leakage prevention safeguards.

Do not use AccountSummary.reportingDate for historical filtering or source row ordering.

Preserve fundJoinDate <= as_of_date eligibility. FundJoinDate alone does not establish historical validity of mutable attributes.

Do not modify, regenerate, overwrite or delete existing historical feature, ground truth or temporal split tables.

Keep the TEST dataset untouched.

9. Expected deliverables

- Reusable Decision Tree training module.
- Reuse of existing evaluation framework.
- Exact Databricks notebook execution code.
- Summary of modified files.
- Relevant focused unit tests.

Keep the implementation minimal, modular and reusable for subsequent Random Forest, XGBoost and LightGBM models.

Do not implement the remaining models at this stage.

Do not execute model training automatically.
