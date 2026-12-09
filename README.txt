Perform classification threshold analysis using the latest successful Logistic Regression model saved in MLflow.

Retrieve the exact MLflow run ID and model artifact information from:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Reuse the fitted preprocessing and trained model pipeline without retraining.

Use the existing April 2024 ground truth and temporal split assignment tables.

Evaluate only VALIDATION records.

Generate predictions once and evaluate the following classification thresholds:

0.4, 0.5, 0.6, 0.7, 0.8 and 0.9.

Display a comparison table containing:

- Classification threshold
- Accuracy
- Precision
- Recall
- F1 score
- True positives
- True negatives
- False positives
- False negatives
- False positive rate
- Predicted churn account count
- Predicted churn percentage

Use distributed Spark processing.

Keep the TEST dataset untouched.

Ensure the 0.5 threshold results reconcile with the latest successful Logistic Regression experiment.

Do not retrain the model, modify existing modules or update persistent tables.

Provide executable Python notebook code only.
