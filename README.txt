# Cell 9 - Compare All 3-Month Models

evaluation_columns = [
    "algorithm",
    "class_weighting",
    "roc_auc",
    "pr_auc",
    "accuracy",
    "precision",
    "recall",
    "f1",
    "confusion_tp",
    "confusion_fp",
    "confusion_fn",
    "confusion_tn",
    "actual_churn",
    "predicted_churn",
    "validation_rows"
]

available_columns = [
    col for col in evaluation_columns
    if col in comparison_3m.columns
]

print("=== 3-MONTH MODEL COMPARISON ===")

display(
    comparison_3m[available_columns]
    .sort_values("pr_auc", ascending=False)
    .reset_index(drop=True)
)

print("\n=== MODEL RANKING BY RECALL ===")

display(
    comparison_3m[available_columns]
    .sort_values("recall", ascending=False)
    .reset_index(drop=True)
)
