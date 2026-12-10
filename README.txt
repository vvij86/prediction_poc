Follow ".github/copilot-instructions.md".

Implement focused hyperparameter tuning for the existing XGBoost model in the Member Retention Analytics project.

XGBoost preliminary results:

- ROC-AUC: 0.7578
- PR-AUC: 0.1745
- Recall: 74.53%
- False negatives: 16,891
- False negative rate: 25.47%
- False positive rate: 36.39%
- Lift at top 10%: 2.25

Our objective is to improve churn detection, particularly reducing false negatives while maintaining reasonable precision and false positive rates.

Requirements:

1. Reuse the existing XGBoost implementation, preprocessing, feature selection and class weighting.
2. Create a separate reusable module named "ml_mscs_mrt_xgboost_tuning.py".
3. Preserve the existing account-level grain, ground truth tables, temporal splits, 12-month feature lookback and 6-month prediction horizon.
4. Limit hyperparameter experimentation to 3 additional meaningful configurations. Avoid exhaustive grid search.
5. Consider max_depth, n_estimators, learning_rate and regularization parameters.
6. Use TRAIN for fitting and VALIDATION for candidate selection. Keep TEST completely untouched.
7. Compare tuned candidates against the existing XGBoost baseline.
8. Perform classification threshold analysis from 0.30 to 0.60 with increments of 0.05 without retraining for each threshold.
9. Capture PR-AUC, ROC-AUC, precision, recall, F1, false negatives, false negative rate, false positive rate, predicted churn percentage, lift and churn capture at top 10%.
10. Recommend the best model and threshold based on the trade-off between missed churners and retention intervention volume.
11. Reuse MLflow tracking and persistent experiment results. Clearly distinguish tuned experiments from preliminary baseline experiments.
12. Preserve genuine zero values. Do not enable sparse optimization that treats zeros as missing.
13. Use num_workers=2 on the upgraded r5.xlarge worker with 32 GB RAM.
14. Strictly verify compatibility with XGBoost 3.1.1, PySpark 4.1.0 and Databricks ML Runtime 18 LTS.
15. Verify fitted-model properties versus methods, supported estimator parameters, probability extraction and MLflow model persistence.
16. Provide a lightweight end-to-end smoke test covering training, evaluation, metadata, logging and isolated persistence before full-volume execution.
17. Ensure cache cleanup after every experiment, including failures.

Do not use AccountSummary.reportingDate for historical filtering or source row ordering.

Preserve fundJoinDate <= as_of_date eligibility. FundJoinDate alone does not establish historical validity of mutable attributes.

Do not modify existing baseline results, feature engineering, PII logic, ground truth or temporal split tables.

Do not install dependencies, execute full-volume training automatically, register models or generate scoring output yet.

Provide exact Databricks notebook execution code in separate plain Python cells.

The immediate objective is to identify and freeze a suitable tuned XGBoost model, which will subsequently be used for independent TEST evaluation and sample ML output generation for Power BI.
