Follow ".github/copilot-instructions.md".

Enhance the existing "ml_mscs_mrt_baseline_model.py" module to automatically capture and persist model evaluation results for comparison across multiple ML algorithms.

The preliminary Logistic Regression baseline model has already completed successfully. Preserve its existing training logic, preprocessing, feature selection, class weighting, classification threshold and validation methodology.

The evaluation framework should be reusable for the following models:

- Logistic Regression
- Decision Tree
- Random Forest
- XGBoost
- LightGBM

Implement the following enhancements.

1. Execution timing

Capture the following timings separately:

- Actual model training time, excluding preprocessing.
- Validation prediction and metric calculation time.
- Total end-to-end experiment execution time, including data preparation, preprocessing, training, validation and MLflow model/artifact logging.

Account for Spark lazy execution when measuring durations. Ensure timing measurements reflect completed operations rather than lazy transformations.

Capture timings in seconds and minutes.

Document the timing boundaries consistently so that all future models can be compared fairly.

2. Experiment and dataset details

Capture:

- Experiment date and time.
- Model name and algorithm.
- Experiment type.
- Ground truth source table.
- Temporal split assignment table.
- Source Delta table versions, where available.
- Training, validation and reserved test date ranges.
- Training, validation and reserved test record counts.
- Training, validation and reserved test snapshot counts.
- Configured temporal split ratio.
- Actual record distribution after gap exclusions.
- Effective training-to-validation ratio.
- Feature lookback period.
- Prediction horizon.
- Training and validation churn rates.
- Class weighting configuration.
- Model hyperparameter configuration.
- Classification threshold.
- Whether hyperparameter tuning was performed.
- Whether cross-validation was performed.
- Cluster configuration, worker count, runtime version and compute details, where available.

Use the existing revised April 2024 datasets:

Ground truth:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024

Temporal split:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024

3. Feature inclusion and exclusion tracking

Preserve the existing feature selection and exclusion logic.

Capture:

- Total available historical features.
- Actual input feature count before encoding.
- Final transformed feature vector dimension.
- Included feature names.
- Excluded feature count.
- Excluded feature names.
- Individual exclusion reasons.

Explicitly capture the following exclusions where applicable:

- AccountEngagementWeb features excluded due to unavailable data.
- Six contribution baseline comparison features excluded due to insufficient historical coverage during training.
- Redundant FUM feature.
- Other completely NULL training features.
- Identifiers, PII, target columns, outcome metadata and leakage-prone columns excluded from model inputs.

Distinguish excluded historical features from non-feature metadata columns when calculating feature counts.

Ensure the included and excluded historical feature counts reconcile against the existing 92-feature inventory.

Do not hardcode feature counts. Derive them from the actual training pipeline.

Determine feature availability using TRAIN data only.

Do not permanently remove any features from the underlying historical feature or ground truth datasets.

AccountEngagementWeb features should remain eligible for future experiments once the data is available, validated and approved.

4. Model evaluation metrics

Capture all existing validation metrics:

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

Preserve the existing classification threshold of 0.5 for this baseline experiment.

Keep the existing class weighting and evaluation methodology unchanged.

Weighted model scores must not be represented as calibrated churn probabilities.

5. MLflow experiment tracking

Log the following in MLflow:

- Model configuration and hyperparameters.
- Dataset details and record counts.
- Execution timings.
- Evaluation metrics.
- Included feature list.
- Excluded feature list with exclusion reasons.
- Preprocessing configuration.
- Fitted preprocessing and model pipeline.
- Cluster configuration where available.

Capture the MLflow experiment ID and run ID for traceability.

Create a new MLflow run for the instrumented Logistic Regression experiment. Preserve the previously completed baseline run.

Do not register or promote the model as Champion.

6. Persistent model evaluation results

Persist one row per successful model experiment into the following Delta table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Requirements:

- Create the table if it does not exist.
- Use a consistent, reusable schema supporting all five proposed models.
- Preserve previous experiment history.
- Ensure idempotency using the MLflow run ID.
- Do not overwrite the entire results table.
- Store feature lists and exclusion reasons using appropriate structured or JSON fields.
- Store numeric metrics and execution timings using appropriate numeric data types.
- Persist only successful experiment results.
- Handle persistence errors explicitly without silently reporting success.

7. Model comparison report

Provide a Databricks SQL query or notebook display code to present a consolidated comparison table with evaluation criteria as rows and model names as columns.

The comparison must support:

- Logistic Regression.
- Decision Tree.
- Random Forest.
- XGBoost.
- LightGBM.

Include dataset volumes, feature counts, training time, validation time, total execution time, model performance metrics and MLflow tracking details.

Display pending models as NULL or Not Run rather than zero.

Support comparison of specific experiment runs using MLflow run IDs, so experiments using different datasets, feature sets or configurations are not accidentally compared as equivalent.

Return a Spark DataFrame containing the completed experiment summary for display in the Databricks notebook.

8. Mandatory safeguards

Preserve:

- Existing 92 historical feature definitions.
- Existing feature selection logic.
- Business-aligned monthly FUM calculation.
- Existing churn labels and business rules.
- exitDateRecorded logic.
- Existing account eligibility rules.
- One row per account_id and as_of_date.
- Existing temporal split assignments.
- Six-month prediction horizon.
- Existing point-in-time and leakage prevention safeguards.
- fundJoinDate-based eligibility.

Do not use AccountSummary.reportingDate for historical filtering or source row ordering.

FundJoinDate alone does not establish historical validity of mutable attributes.

Fit all preprocessing using TRAIN data only.

Keep the TEST dataset untouched. Reserved test metadata may be captured from the existing split assignment, but do not perform test scoring or evaluation.

Do not modify, regenerate, overwrite or delete existing historical feature, ground truth or temporal split tables.

Do not introduce threshold optimization, hyperparameter tuning, cross-validation or new model algorithms at this stage.

9. Expected deliverables

- Updated Logistic Regression baseline module.
- Reusable evaluation metrics and persistence mechanism for future models.
- Automatic MLflow logging.
- Persistent model evaluation results table creation and write logic.
- Consolidated model comparison query.
- Exact Databricks notebook execution code.
- Summary of modified files.
- Relevant unit tests for timing, feature count reconciliation and idempotent persistence.

Keep the implementation minimal, modular and reusable.

Do not execute model training automatically. Do not modify unrelated modules.
