# Cell 16 - Consolidated Threshold Comparison

import pandas as pd
import numpy as np

# 1. Combine existing threshold evaluation results

consolidated_results = pd.concat([
    rf_threshold_results.assign(
        model="Random Forest - Unweighted",
        run_id=candidate_run_id
    ),
    xgb_balanced_threshold_results.assign(
        model="XGBoost - Balanced",
        run_id=xgb_balanced_run_id
    ),
    xgb_unweighted_threshold_results.assign(
        model="XGBoost - Unweighted",
        run_id=xgb_unweighted_run_id
    )
], ignore_index=True)

# 2. Calculate F1 and F2 using exact confusion counts

tp = consolidated_results["actual_churn_detected"]
fp = consolidated_results["false_positives"]
fn = consolidated_results["false_negatives"]

f1_denominator = 2 * tp + fp + fn
f2_denominator = 5 * tp + fp + 4 * fn

consolidated_results["f1_score"] = (
    2 * tp / f1_denominator.replace(0, np.nan)
).fillna(0).round(4)

consolidated_results["f2_score"] = (
    5 * tp / f2_denominator.replace(0, np.nan)
).fillna(0).round(4)

consolidated_results["false_negative_rate_pct"] = (
    fn / (tp + fn) * 100
).round(2)

# 3. Select display columns

cols = [
    "model",
    "scenario",
    "threshold",
    "predicted_churn",
    "actual_churn_detected",
    "false_negatives",
    "false_positives",
    "precision_pct",
    "recall_pct",
    "alert_pct",
    "f1_score",
    "f2_score",
    "lift"
]

# 4. Best F2-score per model

print("=== BEST F2-SCORE PER MODEL ===")

best_f2 = (
    consolidated_results
    .sort_values("f2_score", ascending=False)
    .drop_duplicates("model")
)

display(best_f2[cols])

# 5. Top-risk comparison

print("=== TOP-RISK POPULATION COMPARISON ===")

top_risk_results = consolidated_results[
    consolidated_results["scenario"].str.startswith("Top")
]

display(
    top_risk_results[cols]
    .sort_values(
        ["scenario", "false_negatives"],
        ascending=[True, True]
    )
)

# 6. Lowest false negatives under alert constraints

print("=== LOWEST FALSE NEGATIVES BY ALERT BUDGET ===")

budget_results = []

total_rows = int(
    client.get_run(candidate_run_id)
    .data.metrics["validation_row_count"]
)

for budget in [5, 10, 20, 35, 50]:

    eligible = consolidated_results[
        consolidated_results["predicted_churn"]
        <= total_rows * budget / 100
    ]

    best = (
        eligible
        .sort_values(
            ["false_negatives", "false_positives"]
        )
        .drop_duplicates("model")
        .copy()
    )

    best["max_alert_budget_pct"] = budget

    budget_results.append(best)

display(
    pd.concat(budget_results, ignore_index=True)[
        ["max_alert_budget_pct"] + cols
    ]
)

print("=== COMPARISON COMPLETED ===")
