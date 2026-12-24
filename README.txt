# Cell 25 - Self-contained XGBoost Threshold Optimization

import time
import mlflow
import mlflow.spark
import pandas as pd

from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

start_time = time.time()

client = MlflowClient()

experiment_id = "1074067138973232"

target = "target_churn_3m"

keys = ["account_id", "as_of_date"]

expected_validation_rows = 1750292
expected_actual_churn = 67610


# ============================================================
# 1. Recover completed tuning experiments from MLflow
# ============================================================

tuned_runs = []

for trial_no in ["01", "02", "03"]:

    run_name = (
        f"mrt_tuning_xgboost_3m_balanced_trial_{trial_no}"
    )

    matched_runs = client.search_runs(
        experiment_ids=[experiment_id],
        filter_string=(
            "attributes.status = 'FINISHED' "
            f"AND tags.`mlflow.runName` = '{run_name}'"
        )
    )

    assert len(matched_runs) == 1, (
        f"Expected exactly one completed run for {run_name}, "
        f"found {len(matched_runs)}"
    )

    tuned_runs.append(matched_runs[0])

    print(
        "Recovered:",
        run_name,
        matched_runs[0].info.run_id
    )


# ============================================================
# 2. Recover original baseline experiment
# ============================================================

baseline_run_ids = {
    run.data.tags.get("baseline_run_id")
    for run in tuned_runs
}

assert len(baseline_run_ids) == 1
assert None not in baseline_run_ids

baseline_run_id = next(iter(baseline_run_ids))

baseline_run = client.get_run(baseline_run_id)

assert baseline_run.info.status == "FINISHED"

baseline_params = baseline_run.data.params

print("\nOriginal baseline recovered:", baseline_run_id)


# ============================================================
# 3. Define model configurations
# ============================================================

model_configs = [
    {
        "trial": "original_baseline",
        "run": baseline_run,
        "max_depth": 6,
        "n_estimators": 100,
        "learning_rate": 0.1
    },
    {
        "trial": "trial_01",
        "run": tuned_runs[0],
        "max_depth": 4,
        "n_estimators": 100,
        "learning_rate": 0.1
    },
    {
        "trial": "trial_02",
        "run": tuned_runs[1],
        "max_depth": 6,
        "n_estimators": 200,
        "learning_rate": 0.05
    },
    {
        "trial": "trial_03",
        "run": tuned_runs[2],
        "max_depth": 7,
        "n_estimators": 100,
        "learning_rate": 0.1
    }
]


# ============================================================
# 4. Verify dataset lineage across all models
# ============================================================

dataset_keys = [
    ("feature_source_table", "feature_source_version"),
    ("ground_truth_table", "ground_truth_table_version"),
    ("temporal_split_table", "temporal_split_table_version")
]

for config in model_configs:

    params = config["run"].data.params

    assert params.get("target_column") == target

    assert params.get("class_weighting") == "balanced"

    assert params.get("smoke_test", "").lower() == "false"

    for table_key, version_key in dataset_keys:

        assert params[table_key] == baseline_params[table_key]

        assert (
            params[version_key] == baseline_params[version_key]
        )

print("\nAll four model dataset versions verified")


# ============================================================
# 5. Recover table names and original Delta versions
# ============================================================

feature_table = baseline_params["feature_source_table"]
feature_version = int(
    baseline_params["feature_source_version"]
)

ground_truth_table = baseline_params["ground_truth_table"]
ground_truth_version = int(
    baseline_params["ground_truth_table_version"]
)

split_table = baseline_params["temporal_split_table"]
split_version = int(
    baseline_params["temporal_split_table_version"]
)

print("\nDataset versions:")

print("Feature table:", feature_version)
print("Ground truth table:", ground_truth_version)
print("Temporal split table:", split_version)


# ============================================================
# 6. Load original datasets using Delta time travel
# ============================================================

features = (
    spark.read
    .option("versionAsOf", feature_version)
    .table(feature_table)
)

ground_truth = (
    spark.read
    .option("versionAsOf", ground_truth_version)
    .table(ground_truth_table)
)

temporal_split = (
    spark.read
    .option("versionAsOf", split_version)
    .table(split_table)
)

print("\nAll original Delta datasets loaded")

print("Temporal split columns:", temporal_split.columns)


# ============================================================
# 7. Identify temporal split columns
# ============================================================

split_candidates = [
    "split_name_3m",
    "split_3m",
    "split_assignment_3m",
    "split_name",
    "split",
    "split_assignment",
    "dataset_split",
    "split_type",
    "dataset_split_name",
    "temporal_split",
    "temporal_split_name"
]

split_column = next(
    (
        col for col in split_candidates
        if col in temporal_split.columns
    ),
    None
)

assert split_column is not None, (
    "Unable to identify temporal split column. "
    f"Available columns: {temporal_split.columns}"
)

horizon_candidates = [
    "horizon_months",
    "prediction_horizon_months",
    "target_horizon_months",
    "prediction_horizon",
    "horizon",
    "target_column"
]

horizon_column = next(
    (
        col for col in horizon_candidates
        if col in temporal_split.columns
    ),
    None
)

print("Split column:", split_column)
print("Horizon column:", horizon_column)


# ============================================================
# 8. Reconstruct 3-month validation population
# ============================================================

validation_assignment = temporal_split

if horizon_column is not None:

    normalized_horizon = F.regexp_replace(
        F.lower(
            F.trim(
                F.col(horizon_column).cast("string")
            )
        ),
        "[ _-]",
        ""
    )

    validation_assignment = validation_assignment.filter(
        normalized_horizon.isin(
            "3",
            "3.0",
            "3m",
            "3month",
            "3months",
            "targetchurn3m"
        )
    )

validation_assignment = (
    validation_assignment
    .filter(
        F.upper(
            F.trim(F.col(split_column))
        ) == "VALIDATION"
    )
    .select(*keys)
)

validation_ground_truth = (
    ground_truth
    .select(
        *keys,
        F.col(target).cast("double").alias(target)
    )
)

validation_df = (
    features
    .drop(target, "_split_label")
    .join(
        validation_assignment,
        keys,
        "inner"
    )
    .join(
        validation_ground_truth,
        keys,
        "inner"
    )
    .withColumn(
        "_split_label",
        F.col(target)
    )
)

validation_keys = validation_df.select(
    *keys,
    "_split_label"
)


# ============================================================
# 9. Verify reconstructed validation dataset
# ============================================================

validation_summary = (
    validation_keys
    .agg(
        F.count("*").alias("total_rows"),

        F.countDistinct(
            *keys
        ).alias("distinct_keys"),

        F.sum(
            F.when(
                F.col("_split_label") == 1,
                1
            ).otherwise(0)
        ).alias("actual_churn"),

        F.sum(
            F.when(
                F.col("_split_label").isNull()
                | (~F.col("_split_label").isin(0, 1)),
                1
            ).otherwise(0)
        ).alias("invalid_labels")
    )
    .first()
    .asDict()
)

print("\nValidation dataset summary:")

print(validation_summary)

assert (
    validation_summary["total_rows"]
    == expected_validation_rows
)

assert (
    validation_summary["distinct_keys"]
    == expected_validation_rows
)

assert (
    validation_summary["actual_churn"]
    == expected_actual_churn
)

assert validation_summary["invalid_labels"] == 0

print("Validation population verification: PASSED")


# ============================================================
# 10. Define threshold grid
# ============================================================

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

xgb_threshold_results = []


# ============================================================
# 11. Score all four models sequentially
# ============================================================

for config in model_configs:

    model_start = time.time()

    run = config["run"]
    run_id = run.info.run_id
    trial_name = config["trial"]

    metrics = run.data.metrics

    print("\n" + "=" * 70)
    print("Evaluating:", trial_name)
    print("Run ID:", run_id)
    print("=" * 70)

    model_uri = f"runs:/{run_id}/pipeline_model"

    loaded_model = mlflow.spark.load_model(
        model_uri
    )

    scored_df = (
        loaded_model.transform(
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

    aggregations = [

        F.count("*").alias("total_rows"),

        F.countDistinct(
            *keys
        ).alias("distinct_keys"),

        F.sum(
            F.when(
                label == 1,
                1
            ).otherwise(0)
        ).alias("actual_churn"),

        F.sum(
            F.when(
                score.isNull()
                | F.isnan(score)
                | (score < 0)
                | (score > 1),
                1
            ).otherwise(0)
        ).alias("invalid_scores")
    ]

    for i, threshold in enumerate(threshold_grid):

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

    assert total_rows == expected_validation_rows

    assert result["distinct_keys"] == total_rows

    assert actual_churn == expected_actual_churn

    assert result["invalid_scores"] == 0


    # ========================================================
    # 12. Verify default threshold against original MLflow
    # ========================================================

    default_index = threshold_grid.index(0.5)

    default_tp = result[f"tp_{default_index}"]
    default_fp = result[f"fp_{default_index}"]

    default_fn = actual_churn - default_tp
    default_tn = actual_non_churn - default_fp

    assert default_tp == int(metrics["confusion_tp"])
    assert default_fp == int(metrics["confusion_fp"])
    assert default_fn == int(metrics["confusion_fn"])
    assert default_tn == int(metrics["confusion_tn"])

    print("Default threshold verification: PASSED")


    # ========================================================
    # 13. Calculate threshold metrics
    # ========================================================

    for i, threshold in enumerate(threshold_grid):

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

            "max_depth": config["max_depth"],
            "n_estimators": config["n_estimators"],
            "learning_rate": config["learning_rate"],

            "threshold": threshold,

            "roc_auc": metrics["roc_auc"],
            "pr_auc": metrics["pr_auc"],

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

    print(
        "Runtime (minutes):",
        round(
            (time.time() - model_start) / 60,
            2
        )
    )

    del loaded_model
    del scored_df


# ============================================================
# 14. Consolidate all threshold configurations
# ============================================================

xgb_tuned_threshold_df = pd.DataFrame(
    xgb_threshold_results
)

print(
    "\nTotal threshold configurations:",
    len(xgb_tuned_threshold_df)
)

assert len(xgb_tuned_threshold_df) == 124


# ============================================================
# 15. Select best threshold per model
# ============================================================

xgb_final_comparison = (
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

print("\n" + "=" * 70)
print("XGBOOST THRESHOLD OPTIMIZATION COMPLETED")
print("=" * 70)

print(
    "Total execution time (minutes):",
    round(
        (time.time() - start_time) / 60,
        2
    )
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
        "tn",
        "fn",
        "predicted_churn",
        "predicted_churn_pct",
        "baseline_verified"
    ]].round(6)
)
