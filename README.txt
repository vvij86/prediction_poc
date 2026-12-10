
Follow ".github/copilot-instructions.md".

Implement a preliminary Random Forest classification model for the Member Retention Analytics project using distributed PySpark ML RandomForestClassifier on Databricks ML Runtime.

Reuse the existing implementation patterns from:

- ml_mscs_mrt_baseline_model.py
- ml_mscs_mrt_decision_tree_model.py

Create a separate reusable module named "ml_mscs_mrt_random_forest_model.py".

1. Dataset and feature requirements

- Reuse the same ground truth and temporal split tables used by Logistic Regression and Decision Tree.
- Maintain account-level grain: one row per account_id + as_of_date.
- Retain the existing 12-month feature lookback and 6-month prediction horizon.
- Use TRAIN for training and VALIDATION for evaluation.
- Keep TEST untouched and exclude EXCLUDED records.
- Reuse the existing feature allowlist, exclusion rules, preprocessing and TRAIN-only class weighting.
- Preserve the same historical input features used by the previous models.
- Exclude unavailable AccountEngagementWeb features and TRAIN-all-NULL features using existing logic.
- Retain only one of the duplicate FUM features, consistent with previous models.
- Exclude identifiers, target metadata and leakage-related attributes.
- Do not use AccountSummary.reportingDate for historical filtering or source row ordering.
- Preserve fundJoinDate <= as_of_date eligibility. FundJoinDate alone does not establish historical validity of mutable attributes.

2. Initial Random Forest configuration

Use configurable parameters with conservative initial values considering the current DEV cluster capacity:

- numTrees = 20
- maxDepth = 6
- maxBins = 64
- minInstancesPerNode = 100
- featureSubsetStrategy = sqrt
- subsamplingRate = 0.8
- seed = 42
- classification threshold = 0.5

Do not perform hyperparameter tuning or cross-validation at this stage.

3. Model evaluation

Reuse the existing evaluation methodology and capture:

- ROC-AUC
- PR-AUC
- Accuracy
- Precision
- Recall
- F1 score
- True positives and true negatives
- False positives and false negatives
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
- Cluster configuration and resource details

Use consistent timing boundaries with previous models.

4. MLflow and persistent results

Reuse the existing MLflow logging and Delta persistence framework.

Persist one record per successful experiment run into:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Set:

- model_name = Random Forest
- algorithm = random_forest
- experiment_type = baseline_preliminary
- run_name = mrt_preliminary_random_forest

Ensure Random Forest appears in the existing consolidated model comparison report.

Capture false negative count and false negative rate in the comparison output for all models using existing confusion matrix values.

Do not overwrite previous experiment results.

5. Memory management

Considering the recent XGBoost executor failure:

- Avoid unnecessary dense vector conversion.
- Avoid collecting large datasets to the driver.
- Avoid unnecessary caching.
- Release model-specific cached datasets after execution, including failed runs.
- Preserve genuine zero values.
- Do not reduce the training dataset or change cluster configurations.

6. Implementation restrictions

- Do not modify existing Logistic Regression, Decision Tree or XGBoost training behaviour.
- Do not change feature engineering, ground truth or temporal split logic.
- Do not implement the proposed DOB or PII masking changes as part of this task.
- Do not register or promote any model.
- Do not install pytest or troubleshoot local test dependencies.
- Perform static code checks and report any validation limitations.
- Do not execute model training automatically.

Provide the exact Databricks notebook execution code in separate cells for configuration, training, persisted experiment summary and consolidated model comparison.
