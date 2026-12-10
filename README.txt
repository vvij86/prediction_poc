Follow ".github/copilot-instructions.md".

Implement a preliminary LightGBM classification model for the Member Retention Analytics project on Databricks ML Runtime.

Reuse the existing implementation patterns from:

- ml_mscs_mrt_baseline_model.py
- ml_mscs_mrt_decision_tree_model.py
- ml_mscs_mrt_random_forest_model.py
- ml_mscs_mrt_xgboost_model.py

Create a separate reusable module named "ml_mscs_mrt_lightgbm_model.py".

1. Runtime compatibility — mandatory

Our current Databricks environment:

- Databricks ML Runtime: 18 LTS
- Spark/PySpark: 4.1.0
- Scala: 2.13
- Worker type: r5.xlarge
- Worker memory: 32 GB
- Worker cores: 4

Evaluate whether distributed LightGBM through SynapseML is compatible with this exact runtime and Scala version.

- Verify package availability, dependencies and supported APIs.
- Do not assume that SynapseML is installed or compatible.
- Provide a lightweight Databricks runtime pre-check cell.
- Do not install packages or modify cluster libraries automatically.
- If distributed LightGBM is incompatible, report the blocker and recommend a safe alternative without collecting the full dataset to the driver.

2. Dataset and feature requirements

- Reuse the same ground truth and temporal split tables as the previous four models.
- Maintain one row per account_id + as_of_date.
- Preserve the 12-month feature lookback and 6-month prediction horizon.
- Use TRAIN for fitting and VALIDATION for evaluation.
- Keep TEST untouched and exclude EXCLUDED records.
- Reuse existing feature allowlist, exclusions and preprocessing.
- Retain the same 72 historical input features, subject to existing feature selection logic.
- Maintain consistent TRAIN-only class weighting.
- Exclude unavailable AccountEngagementWeb features, TRAIN-all-NULL features, duplicate FUM features, identifiers and leakage-related attributes.
- Preserve genuine zero values and existing NULL handling.
- Do not use AccountSummary.reportingDate for historical filtering or source row ordering.
- Preserve fundJoinDate <= as_of_date eligibility. FundJoinDate alone does not establish historical validity of mutable attributes.

3. Preliminary model configuration

Use conservative, configurable initial parameters:

- Number of iterations: 100
- Learning rate: 0.1
- Maximum depth: 6
- Number of leaves: 31
- Feature fraction: 0.8
- Bagging fraction: 0.8
- Bagging frequency: 1
- Random seed: 42
- Classification threshold: 0.5

Map these parameters to the actual supported LightGBM API names after compatibility verification.

Do not apply duplicate class balancing through both sample weights and imbalance parameters.

Do not perform hyperparameter tuning or cross-validation at this stage.

4. Evaluation criteria

Reuse the existing evaluation methodology and capture:

- ROC-AUC
- PR-AUC
- Accuracy
- Precision
- Recall
- F1 score
- True positives
- True negatives
- False positives
- False negatives
- False positive rate
- False negative rate
- Lift at top 10%
- Churn capture rate at top 10%
- Feature importance
- Training, validation and reserved test record counts
- Included and excluded historical feature counts
- Final transformed feature dimensions
- Training time
- Validation time
- Total execution time
- Cluster configuration details

Maintain consistent metric calculations and timing boundaries across all five models.

5. MLflow and persistent results

Reuse the existing MLflow logging and Delta persistence framework.

Persist one record per successful experiment into:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Set:

- model_name = LightGBM
- algorithm = lightgbm
- experiment_type = baseline_preliminary
- run_name = mrt_preliminary_lightgbm

Ensure LightGBM appears in the existing consolidated model comparison report alongside Logistic Regression, Decision Tree, Random Forest and XGBoost.

Preserve all previous experiment results.

6. Mandatory end-to-end smoke test

Before recommending full-volume training, provide a lightweight smoke test covering the entire execution path using a small representative subset of TRAIN and VALIDATION records.

Strictly verify:

- Estimator constructor and supported parameters.
- Model fitting.
- Prediction and probability extraction.
- Fitted-model properties versus estimator methods.
- Feature importance extraction.
- Model metadata extraction.
- Evaluation metrics.
- MLflow model and artifact logging.
- Delta result persistence using an isolated smoke-test destination.
- Cache cleanup after successful and failed execution.

Prevent recurrence of the previously encountered errors:

- Unsupported objective parameter in SparkXGBClassifier.
- Calling a fitted-model integer property as a method.
- Executor termination caused by excessive memory consumption.

Static checks alone are not sufficient. Clearly distinguish checks actually executed from checks pending Databricks execution.

Do not contaminate the main model evaluation results table with smoke-test results.

7. Memory management

- Avoid collecting large datasets to the driver.
- Avoid unnecessary dense vector conversions.
- Avoid unnecessary caching.
- Release model-specific cached datasets using finally blocks.
- Do not reduce the dataset for the actual preliminary experiment.
- Do not change cluster configurations.

8. Implementation restrictions

- Do not modify previous model training behaviour.
- Do not modify feature engineering, ground truth or temporal split logic.
- Do not implement DOB or PII masking changes.
- Do not register or promote any model.
- Do not install pytest or troubleshoot local test dependencies.
- Do not automatically execute full-volume training.
- Do not implement additional algorithms or hyperparameter tuning.

Provide exact Databricks notebook execution code as separate plain Python cells, not JSON:

Cell 1: Runtime and dependency compatibility pre-check.

Cell 2: Lightweight end-to-end smoke test.

Cell 3: Imports and full-volume model configuration.

Cell 4: Full-volume training and evaluation.

Cell 5: Persisted experiment summary.

Cell 6: Consolidated five-model comparison.

Proceed with full-volume training only after the runtime compatibility and smoke-test checks pass.
