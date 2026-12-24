# Cell 25 - Tuned XGBoost Threshold Optimization

import mlflow
import pandas as pd

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array


# 1. Define threshold grid

xgb_threshold_grid = [
    0.001, 0.005, 0.01, 0.015,
    0.02, 0.025, 0.03, 0.035,
    0.04, 0.045, 0.05, 0.075,
    0.10, 0.15, 0.20, 0.25,
    0.30, 0.35, 0.40, 0.45,
    0.50, 0.55, 0.60, 0.65,
    0.70, 0.75, 0.80, 0.85,
    0.90, 0.95, 0.99
]

xgb_threshold_results = []

target = "target_churn_3m"
keys = ["account_id", "as_of_date"]


# 2. Evaluate each tuned model sequentially

for _, trial in xgb_tuning_df.iterrows():

    run_id = trial["run_id"]
    trial_name = trial["trial"]

    print("\n" + "=" * 70)
    print("Evaluating:", trial_name)
    print("Run ID:", run_id)
    print("=" * 70)

    # Load saved model

    model_uri = f"runs:/{run_id}/pipeline_model"

    tuned_model = mlflow.spark.load_model(
        model_uri
    )

    # Score original validation dataset

    scored_df = (
        tuned_model.transform(
            validation_df.drop(
                target,
                "_split_label"
            )
        )
        .select(
            *keys,
            vector_to_array(
                F.col("probability")
            )[1].alias("churn_score")
        )
        .join(
            validation_keys,
            keys,
            "inner"
        )
    )

    score = F.col("churn_score")
    label = F.col("_split_label")

    # Validate scoring population

    aggregations = [
        F.count("*").alias("total_rows"),

        F.countDistinct(
            *keys
        ).alias("distinct_keys"),

        F.sum(
            F.when(label == 1, 1).otherwise(0)
        ).alias("actual_churn"),

        F.sum(
            F.when(
                score.isNull()
                | F.isnan(score)
                | (score < 0)
                | (score > 1),
                1
            ).otherwise(0)
        ).alias("invalid_scores"),

        F.sum(
            F.when(
                label.isNull()
                | (~label.isin(0, 1)),
                1
            ).otherwise(0)
        ).alias("invalid_labels")
    ]

    # Build threshold-level aggregations

    for i, threshold in enumerate(
        xgb_threshold_grid
    ):

        aggregations.extend([

            F.sum(
                F.when(
                    (score >= threshold)
                    & (label == 1),
                    1
                ).otherwise(0)
            ).alias(f"tp_{i}"),

            F.sum(
                F.when(
                    (score >= threshold)
                    & (label == 0),
                    1
                ).otherwise(0)
            ).alias(f"fp_{i}")
        ])

    result = (
        scored_df
        .agg(*aggregations)
        .first()
        .asDict()
    )

    total_rows = result["total_rows"]
    actual_churn = result["actual_churn"]
    actual_non_churn = total_rows - actual_churn

    assert total_rows == 1750292
    assert result["distinct_keys"] == total_rows
    assert actual_churn == 67610
    assert result["invalid_scores"] == 0
    assert result["invalid_labels"] == 0

    # 3. Verify default threshold against MLflow

    default_index = xgb_threshold_grid.index(0.5)

    default_tp = result[f"tp_{default_index}"]
    default_fp = result[f"fp_{default_index}"]

    default_fn = actual_churn - default_tp
    default_tn = actual_non_churn - default_fp

    assert default_tp == int(trial["tp"])
    assert default_fp == int(trial["fp"])
    assert default_fn == int(trial["fn"])
    assert default_tn == int(trial["tn"])

    print("Default threshold verification: PASSED")

    # 4. Calculate metrics for every threshold

    for i, threshold in enumerate(
        xgb_threshold_grid
    ):

        tp = result[f"tp_{i}"]
        fp = result[f"fp_{i}"]

        fn = actual_churn - tp
        tn = actual_non_churn - fp

        predicted_churn = tp + fp

        precision = (
            tp / predicted_churn
            if predicted_churn > 0
            else 0.0
        )

        recall = tp / actual_churn

        f1 = (
            2 * precision * recall
            / (precision + recall)
            if precision + recall > 0
            else 0.0
        )

        accuracy = (tp + tn) / total_rows

        xgb_threshold_results.append({

            "algorithm": "XGBoost",
            "class_weighting": "balanced",
            "trial": trial_name,
            "run_id": run_id,

            "max_depth": trial["max_depth"],
            "n_estimators": trial["n_estimators"],
            "learning_rate": trial["learning_rate"],

            "threshold": threshold,
            "roc_auc": trial["roc_auc"],
            "pr_auc": trial["pr_auc"],

            "precision": precision,
            "recall": recall,
            "f1": f1,
            "accuracy": accuracy,

            "tp": tp,
            "fp": fp,
            "tn": tn,
            "fn": fn,

            "predicted_churn": predicted_churn,

            "predicted_churn_pct": (
                predicted_churn / total_rows * 100
            ),

            "baseline_verified": True
        })

    print("Completed:", trial_name)

    del tuned_model
    del scored_df


# 5. Consolidated threshold results

xgb_tuned_threshold_df = pd.DataFrame(
    xgb_threshold_results
)

print(
    "Total threshold configurations:",
    len(xgb_tuned_threshold_df)
)


# 6. Select best F1 threshold per trial

xgb_tuned_best = (
    xgb_tuned_threshold_df
    .sort_values(
        ["f1", "precision"],
        ascending=[False, False]
    )
    .drop_duplicates(
        subset=["trial"],
        keep="first"
    )
    .reset_index(drop=True)
)


# 7. Include original balanced XGBoost baseline

xgb_original_best = best_thresholds.loc[
    (best_thresholds["algorithm"] == "XGBoost")
    & (
        best_thresholds["class_weighting"]
        == "balanced"
    )
].copy()

xgb_original_best["trial"] = "original_baseline"
xgb_original_best["max_depth"] = 6
xgb_original_best["n_estimators"] = 100
xgb_original_best["learning_rate"] = 0.1


# 8. Final comparison

xgb_final_comparison = pd.concat(
    [
        xgb_original_best,
        xgb_tuned_best
    ],
    ignore_index=True
)

xgb_final_comparison = (
    xgb_final_comparison
    .sort_values("f1", ascending=False)
    .reset_index(drop=True)
)

display(
    xgb_final_comparison[[
        "trial",
        "max_depth",
        "n_estimators",
        "learning_rate",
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
