comparison_df = runs.copy()

# Extract model details from full-volume run names
details = comparison_df["tags.mlflow.runName"].str.extract(
    r"^mrt_preliminary_(baseline_logreg|random_forest|xgboost|gbt)_([123])m_(balanced|unweighted)$"
)

details.columns = [
    "algorithm",
    "horizon_months",
    "class_weighting"
]

comparison_df = comparison_df.join(details)

# Exclude smoke tests and other non-baseline runs
comparison_df = comparison_df[
    comparison_df["algorithm"].notna()
    & (
        comparison_df["params.smoke_test"]
        .astype(str)
        .str.lower() == "false"
    )
].copy()

comparison_df["horizon_months"] = (
    comparison_df["horizon_months"].astype(int)
)

comparison_df["algorithm"] = comparison_df["algorithm"].replace({
    "baseline_logreg": "Logistic Regression",
    "random_forest": "Random Forest",
    "xgboost": "XGBoost",
    "gbt": "GBTClassifier"
})

metric_columns = [
    "roc_auc",
    "pr_auc",
    "accuracy",
    "precision",
    "recall",
    "f1",
    "confusion_tp",
    "confusion_tn",
    "confusion_fp",
    "confusion_fn"
]

for metric in metric_columns:
    comparison_df[metric] = comparison_df[
        f"metrics.{metric}"
    ]

comparison_df["validation_rows"] = (
    comparison_df["confusion_tp"]
    + comparison_df["confusion_tn"]
    + comparison_df["confusion_fp"]
    + comparison_df["confusion_fn"]
)

comparison_df["predicted_churn"] = (
    comparison_df["confusion_tp"]
    + comparison_df["confusion_fp"]
)

comparison_df["actual_churn"] = (
    comparison_df["confusion_tp"]
    + comparison_df["confusion_fn"]
)

keys = [
    "algorithm",
    "horizon_months",
    "class_weighting"
]

assert not comparison_df.duplicated(keys).any(), \
    "Duplicate full-volume experiments detected"

assert len(comparison_df) == 24, \
    f"Expected 24 experiments, found {len(comparison_df)}"

comparison_df = comparison_df[
    keys + metric_columns + [
        "validation_rows",
        "actual_churn",
        "predicted_churn",
        "run_id"
    ]
].sort_values(keys).reset_index(drop=True)

print("Total full-volume experiments:", len(comparison_df))

display(comparison_df.round(4))
