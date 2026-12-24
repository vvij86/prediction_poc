# Cell 20 - Shortlist best threshold per model

verified_results = threshold_comparison[
    threshold_comparison["baseline_verified"]
].copy()

best_thresholds = (
    verified_results
    .sort_values("f1", ascending=False)
    .drop_duplicates([
        "algorithm",
        "class_weighting"
    ])
    .reset_index(drop=True)
)

display(
    best_thresholds[[
        "algorithm",
        "class_weighting",
        "threshold",
        "roc_auc",
        "pr_auc",
        "precision",
        "recall",
        "f1",
        "accuracy",
        "tp",
        "fp",
        "fn",
        "predicted_churn",
        "predicted_churn_pct"
    ]].round(6)
)
