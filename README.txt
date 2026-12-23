import pandas as pd

rows = []

for weighting, results in [
    ("Unweighted", full_xgb_unweighted_results),
    ("Balanced", full_xgb_balanced_results),
]:
    for horizon, result in results.items():

        metrics = result.get("metrics", {})

        rows.append({
            "Horizon": f"{horizon}M",
            "Class Weighting": weighting,
            "ROC-AUC": metrics.get("roc_auc"),
            "PR-AUC": metrics.get("pr_auc"),
            "Accuracy": metrics.get("accuracy"),
            "Precision": metrics.get("precision"),
            "Recall": metrics.get("recall"),
            "F1": metrics.get("f1"),
            "TP": metrics.get("confusion_tp"),
            "FP": metrics.get("confusion_fp"),
            "TN": metrics.get("confusion_tn"),
            "FN": metrics.get("confusion_fn"),
        })

display(pd.DataFrame(rows).round(4))
