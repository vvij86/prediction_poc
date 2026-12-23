import pandas as pd

rows = []

for weighting, results in [
    ("Unweighted", full_xgb_unweighted_results),
    ("Balanced", full_xgb_balanced_results),
]:
    for horizon, result in results.items():

        m = result.get("metrics", {})
        t = result.get("timings", {})

        rows.append({
            "Model": "XGBoost",
            "Horizon": f"{horizon}M",
            "Weighting": weighting,
            "ROC-AUC": m.get("roc_auc"),
            "PR-AUC": m.get("pr_auc"),
            "Accuracy": m.get("accuracy"),
            "Precision": m.get("precision"),
            "Recall": m.get("recall"),
            "F1": m.get("f1"),
            "TP": m.get("confusion_tp"),
            "FP": m.get("confusion_fp"),
            "TN": m.get("confusion_tn"),
            "FN": m.get("confusion_fn"),
            "Execution Minutes": (
                t.get("total_execution_time_seconds", 0) / 60
            ),
            "Run ID": result.get("run_id"),
        })

display(pd.DataFrame(rows).round(4))
