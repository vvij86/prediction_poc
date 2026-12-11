Full-volume XGBoost tuning completed successfully.

Using the existing tuning_result and persisted MLflow results, display:

1. Comparison of all four candidates at the same threshold of 0.5.
2. Threshold comparison from 0.30 to 0.60 for the recommended balanced_regularized_mid_depth candidate.
3. ROC-AUC, PR-AUC, precision, recall, F1, false negatives, false positive rate, predicted churn percentage, lift and churn capture at top 10%.
4. Actual hyperparameters of all four candidates.

Do not retrain any model, modify code or access TEST data.

Use only existing completed full-volume tuning results, not smoke test results.
