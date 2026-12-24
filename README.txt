import numpy as np
import pandas as pd
import mlflow
import json

scored = full_refit_model.transform(
    opt_validation
).select(
    "label",
    vector_to_array("probability")[1].alias("p")
).persist(StorageLevel.DISK_ONLY)

try:

    rows = Bucketizer(
        splits=threshold_grid.tolist() + [float("inf")],
        inputCol="p",
        outputCol="bucket"
    ).transform(scored).groupBy(
        "bucket", "label"
    ).count().collect()

    counts = np.zeros((len(threshold_grid), 2))

    for r in rows:
        counts[int(r.bucket), int(r.label)] = r["count"]

    assert counts.sum() == sum(r["count"] for r in val_counts)

    cumulative = counts[::-1].cumsum(axis=0)[::-1]

    tp = cumulative[:, 1]
    fp = cumulative[:, 0]
    fn = tp[0] - tp
    tn = fp[0] - fp

    full_threshold_results = pd.DataFrame({
        "threshold": threshold_grid,
        "precision": tp / np.maximum(tp + fp, 1),
        "recall": tp / np.maximum(tp + fn, 1),
        "f1": 2 * tp / np.maximum(2*tp + fn + fp, 1),
        "f2": 5 * tp / np.maximum(5*tp + 4*fn + fp, 1),
        "tp": tp.astype(int),
        "fp": fp.astype(int),
        "fn": fn.astype(int),
        "tn": tn.astype(int),
        "predicted_churn": (tp + fp).astype(int)
    })

    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="p"
    )

    pr_auc = evaluator.evaluate(
        scored, {evaluator.metricName: "areaUnderPR"}
    )

    roc_auc = evaluator.evaluate(
        scored, {evaluator.metricName: "areaUnderROC"}
    )

    best = full_threshold_results.loc[
        full_threshold_results["f2"].idxmax()
    ]

    print("PR-AUC:", pr_auc)
    print("ROC-AUC:", roc_auc)
    print("BEST F2 CONFIGURATION")

    display(pd.DataFrame([best]).round(4))

    options = []

    def add_option(name, data, metric):
        if not data.empty:
            row = data.loc[data[metric].idxmax()].to_dict()
            row["scenario"] = name
            options.append(row)
        else:
            print(name, "- Not achieved")

    df = full_threshold_results

    add_option("Best F2", df, "f2")

    for p in [0.40, 0.50, 0.60, 0.70, 0.80]:
        add_option(
            f"Max recall at {p:.0%} precision",
            df[df["precision"] >= p],
            "recall"
        )

    for r in [0.55, 0.60, 0.70, 0.80]:
        add_option(
            f"Max precision at {r:.0%} recall",
            df[df["recall"] >= r],
            "precision"
        )

    full_summary = pd.DataFrame(options)

    display(full_summary[[
        "scenario", "threshold", "precision",
        "recall", "f1", "f2", "tp", "fp", "fn",
        "predicted_churn"
    ]].round(4))

    with mlflow.start_run(run_id=refit_run_id):

        mlflow.log_metrics({
            **{
                f"validation_{k}": float(v)
                for k, v in best.to_dict().items()
            },
            "validation_pr_auc": float(pr_auc),
            "validation_roc_auc": float(roc_auc)
        })

        mlflow.log_dict(
            {
                "threshold_results": json.loads(
                    full_threshold_results.to_json(
                        orient="records"
                    )
                )
            },
            "full_volume_threshold_results.json"
        )

    print("FULL-VOLUME EVALUATION COMPLETED")

finally:
    scored.unpersist()
