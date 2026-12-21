Follow ".github/copilot-instructions.md".

Review the existing "ml_mscs_mrt_baseline_model.py", temporal split implementation and configuration file. Update the baseline Logistic Regression implementation to support the revised 1M, 2M and 3M cumulative churn targets.

Requirements:

1. Consume the persisted multi-horizon temporal split assignment table and reconstruct the corresponding feature datasets using existing configuration and join keys.
2. Train three independent Logistic Regression models using:
   - "target_churn_1m"
   - "target_churn_2m"
   - "target_churn_3m"
3. Use only TRAIN records for model fitting and VALIDATION records for performance evaluation.
4. Exclude TEST, GAP and reserved QA records from training and evaluation at this stage.
5. Reuse the validated feature list. Exclude all target columns, identifiers and leakage-related fields from model inputs.
6. Fit preprocessing transformations using training data only.
7. Handle class imbalance appropriately. Retain an unweighted baseline and support configurable class weighting calculated from training data only.
8. Capture the following validation metrics for each horizon:
   - PR-AUC (primary comparison metric)
   - ROC-AUC
   - Precision
   - Recall
   - F1-score
   - Accuracy
   - Confusion matrix
9. Log model parameters, feature list, split information, model artifacts and validation metrics in MLflow using existing naming conventions.
10. Make the prediction horizon configurable so each model can be executed independently.
11. Support a lightweight smoke test before full dataset training, including post-fit evaluation and MLflow logging.
12. Verify API compatibility with the existing Databricks ML Runtime.

Do not tune models using internal test or QA data. Do not register any model as Champion at this stage.

Do not modify feature engineering, ground truth or temporal split logic. Avoid unnecessary refactoring and local dependency installations.

Perform static and syntax checks only. Provide exact Databricks execution commands for smoke testing and full training for all three horizons.
