# Cell 19 - Consolidated threshold optimisation

import gc
import mlflow.spark

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

threshold_grid = [
    0.001, 0.005, 0.01, 0.015,
    0.02, 0.025, 0.03, 0.035,
    0.04, 0.045, 0.05, 0.075,
    0.10, 0.15, 0.20, 0.25,
    0.30, 0.35, 0.40, 0.45,
    0.50, 0.55, 0.60, 0.65,
    0.70, 0.75, 0.80, 0.85,
    0.90, 0.95, 0.99
]

threshold_results_by_run = globals().get(
    "threshold_results_by_run", {}
)

assert target == "target_churn_3m"

for _, candidate_row in comparison_3m.iterrows():

    rid = candidate_row["run_id"]
    algorithm = candidate_row["algorithm"]
    weighting = candidate_row["class_weighting"]

    if rid in threshold_results_by_run:
        print(f"Skipping completed: {algorithm} - {weighting}")
        continue

    print(f"\nProcessing: {algorithm} - {weighting}")

    # Reuse existing RF diagnostic
    if (
        algorithm == "Random Forest"
        and weighting == "unweighted"
        and rid == candidate_run_id
    ):
        scored = rf_diagnostic

    else:

        uri = f"runs:/{rid}/pipeline_model"

        scoring_model = mlflow.spark.load_model(uri)

        scored = (
            scoring_model.transform(
                validation_df.drop(target, "_split_label")
            )
            .select(
                *keys,
                vector_to_array(F.col("probability"))[1]
                .alias("churn_score")
            )
            .join(validation_keys, keys, "inner")
        )

    # Calculate all thresholds in one aggregation
    expressions = [
        F.count("*").alias("total_rows"),
        F.countDistinct(*keys).alias("distinct_keys"),
        F.sum("_split_label").alias("actual_churn"),

        F.sum(
            F.when(
                F.col("churn_score").isNull()
                | F.isnan("churn_score")
                | (F.col("churn_score") < 0)
                | (F.col("churn_score") > 1),
                1
            ).otherwise(0)
        ).alias("invalid_scores"),

        F.sum(
            F.when(
                F.col("_split_label").isNull()
                | (~F.col("_split_label").isin(0, 1)),
                1
            ).otherwise(0)
        ).alias("invalid_labels")
    ]

    for i, t in enumerate(threshold_grid):

        predicted = F.col("churn_score") >= t

        expressions.extend([
            F.sum(
                F.when(
                    predicted & (F.col("_split_label") == 1),
                    1
                ).otherwise(0)
            ).alias(f"tp_{i}"),

            F.sum(
                F.when(
                    predicted & (F.col("_split_label") == 0),
                    1
                ).otherwise(0)
            ).alias(f"fp_{i}")
        ])

    agg = scored.agg(*expressions).first()

    total = int(agg["total_rows"])
    actual = int(agg["actual_churn"])

    assert total == 1750292
    assert agg["distinct_keys"] == total
    assert actual == 67610
    assert agg["invalid_scores"] == 0
    assert agg["invalid_labels"] == 0

    model_results = []

    for i, t in enumerate(threshold_grid):

        tp = int(agg[f"tp_{i}"])
        fp = int(agg[f"fp_{i}"])
        fn = actual - tp
        tn = total - actual - fp

        precision = tp / (tp + fp) if tp + fp else 0
        recall = tp / actual if actual else 0

        f1 = (
            2 * precision * recall / (precision + recall)
            if precision + recall else 0
        )

        model_results.append({
            "algorithm": algorithm,
            "class_weighting": weighting,
            "threshold": t,
            "roc_auc": candidate_row["roc_auc"],
            "pr_auc": candidate_row["pr_auc"],
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "accuracy": (tp + tn) / total,
            "tp": tp,
            "fp": fp,
            "tn": tn,
            "fn": fn,
            "predicted_churn": tp + fp,
            "predicted_churn_pct": (tp + fp) / total * 100,
            "run_id": rid
        })

    # Verify original threshold metrics
    baseline = next(
        r for r in model_results
        if r["threshold"] == 0.5
    )

    baseline_verified = all([
        baseline["tp"] == candidate_row["confusion_tp"],
        baseline["fp"] == candidate_row["confusion_fp"],
        baseline["tn"] == candidate_row["confusion_tn"],
        baseline["fn"] == candidate_row["confusion_fn"]
    ])

    for r in model_results:
        r["baseline_verified"] = baseline_verified

    threshold_results_by_run[rid] = model_results

    print("Original threshold verified:", baseline_verified)
    print(f"Completed: {algorithm} - {weighting}")

    del scored

    if "scoring_model" in locals():
        del scoring_model

    gc.collect()

threshold_comparison = pd.DataFrame([
    row
    for model_rows in threshold_results_by_run.values()
    for row in model_rows
])

print("\nCompleted models:", len(threshold_results_by_run))
print("Total threshold results:", len(threshold_comparison))

display(threshold_comparison.round(6))
