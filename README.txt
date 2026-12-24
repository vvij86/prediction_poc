# Cell 27 - Random Forest Threshold Optimization
# Self-contained - No dependency on previous cells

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

expected_rows = 1750292
expected_churn = 67610


# ============================================================
# 1. Recover trained Random Forest models
# ============================================================

tuned_runs = []

for trial_no in ["01", "02", "03"]:

    run_name = (
        f"mrt_tuning_random_forest_3m_unweighted_"
        f"trial_{trial_no}"
    )

    matched_runs = client.search_runs(
        experiment_ids=[experiment_id],
        filter_string=(
            "attributes.status = 'FINISHED' "
            f"AND tags.`mlflow.runName` = '{run_name}'"
        )
    )

    assert len(matched_runs) == 1, (
        f"Expected one completed run for {run_name}, "
        f"found {len(matched_runs)}"
    )

    tuned_runs.append(matched_runs[0])

    print(
        "Recovered:",
        run_name,
        matched_runs[0].info.run_id
    )


# ============================================================
# 2. Recover original baseline model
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

print("Original baseline:", baseline_run_id)


# ============================================================
# 3. Define model configurations
# ============================================================

model_configs = [
    {
        "trial": "original_baseline",
        "run": baseline_run,
        "num_trees": 20,
        "max_depth": 6,
        "min_instances_per_node": 100
    },
    {
        "trial": "trial_01",
        "run": tuned_runs[0],
        "num_trees": 40,
        "max_depth": 6,
        "min_instances_per_node": 100
    },
    {
        "trial": "trial_02",
        "run": tuned_runs[1],
        "num_trees": 20,
        "max_depth": 8,
        "min_instances_per_node": 100
    },
    {
        "trial": "trial_03",
        "run": tuned_runs[2],
        "num_trees": 20,
        "max_depth": 6,
        "min_instances_per_node": 50
    }
]


# ============================================================
# 4. Verify dataset lineage
# ============================================================

dataset_keys = [
    ("feature_source_table", "feature_source_version", 29),
    ("ground_truth_table", "ground_truth_table_version", 3),
    ("temporal_split_table", "temporal_split_table_version", 0)
]

for config in model_configs:

    params = config["run"].data.params

    assert params["target_column"] == target

    assert params["class_weighting"] == "unweighted"

    assert params["smoke_test"].lower() == "false"

    for table_key, version_key, expected in dataset_keys:

        assert (
            params[table_key]
            == baseline_params[table_key]
        )

        assert int(params[version_key]) == expected

print("\nDataset lineage verification: PASSED")


# ============================================================
# 5. Load original Delta dataset versions
# ============================================================

features = (
    spark.read
    .option("versionAsOf", 29)
    .table(
        baseline_params["feature_source_table"]
    )
)

ground_truth = (
    spark.read
    .option("versionAsOf", 3)
    .table(
        baseline_params["ground_truth_table"]
    )
)

temporal_split = (
    spark.read
    .option("versionAsOf", 0)
    .table(
        baseline_params["temporal_split_table"]
    )
)

print("Original Delta datasets loaded")


# ============================================================
# 6. Identify temporal split columns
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
    f"Split column not identified: {temporal_split.columns}"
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
# 7. Reconstruct original validation dataset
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
    ground_truth.select(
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
# 8. Verify validation population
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

print("\nValidation summary:")

print(validation_summary)

assert validation_summary["total_rows"] == expected_rows

assert validation_summary["distinct_keys"] == expected_rows

assert validation_summary["actual_churn"] == expected_churn

assert validation_summary["invalid_labels"] == 0

print("Validation population verification: PASSED")


# ============================================================
# 9. Define expanded Random Forest threshold grid
# ============================================================

standard_thresholds = [
    0.001, 0.005, 0.01, 0.015,
    0.02, 0.025, 0.03, 0.035,
    0.04, 0.045, 0.05, 0.075,
    0.10, 0.15, 0.20, 0.25,
    0.30, 0.35, 0.40, 0.45,
    0.50, 0.55, 0.60, 0.65,
    0.70, 0.75, 0.80, 0.85,
    0.90, 0.95, 0.99
]

# More granular evaluation in the important RF range

fine_thresholds = [
    round(i / 1000, 3)
    for i in range(25, 51)
]

additional_thresholds = [
    0.055, 0.06, 0.065, 0.07
]

rf_threshold_grid = sorted(
    set(
        standard_thresholds
        + fine_thresholds
        + additional_thresholds
    )
)

print(
    "Thresholds per model:",
    len(rf_threshold_grid)
)

rf_threshold_results = []


# ============================================================
# 10. Evaluate four saved models sequentially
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

    loaded_model = mlflow.spark.load_model(
        f"runs:/{run_id}/pipeline_model"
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

        F.min(score).alias("min_score"),

        F.max(score).alias("max_score"),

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

    for i, threshold in enumerate(rf_threshold_grid):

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

    assert total_rows == expected_rows

    assert result["distinct_keys"] == total_rows

    assert actual_churn == expected_churn

    assert result["invalid_scores"] == 0

    print(
        "Score range:",
        result["min_score"],
        result["max_score"]
    )


    # ========================================================
    # 11. Verify default threshold against MLflow
    # ========================================================

    default_index = rf_threshold_grid.index(0.5)

    default_tp = result[f"tp_{default_index}"]
    default_fp = result[f"fp_{default_index}"]

    default_fn = actual_churn - default_tp

    default_tn = actual_non_churn - default_fp

    assert default_tp == int(metrics["confusion_tp"])

    assert default_fp == int(metrics["confusion_fp"])

    assert default_fn == int(metrics["confusion_fn"])

    assert default_tn == int(metrics["confusion_tn"])

    print("Default threshold verification: PASSED")


    # Additional verification for original RF baseline

    if trial_name == "original_baseline":

        previous_index = rf_threshold_grid.index(0.05)

        assert result[f"tp_{previous_index}"] == 32601

        assert result[f"fp_{previous_index}"] == 49

        print("Original optimized threshold verification: PASSED")


    # ========================================================
    # 12. Calculate metrics for every threshold
    # ========================================================

    for i, threshold in enumerate(rf_threshold_grid):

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

        rf_threshold_results.append({

            "algorithm": "Random Forest",

            "class_weighting": "unweighted",

            "trial": trial_name,

            "run_id": run_id,

            "num_trees": config["num_trees"],

            "max_depth": config["max_depth"],

            "min_instances_per_node": (
                config["min_instances_per_node"]
            ),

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
# 13. Consolidate threshold results
# ============================================================

rf_tuned_threshold_df = pd.DataFrame(
    rf_threshold_results
)

assert (
    len(rf_tuned_threshold_df)
    == len(model_configs) * len(rf_threshold_grid)
)

print(
    "\nTotal threshold configurations:",
    len(rf_tuned_threshold_df)
)


# ============================================================
# 14. Select best F1 threshold per model
# ============================================================

rf_final_comparison = (
    rf_tuned_threshold_df
    .sort_values(
        ["f1", "precision", "threshold"],
        ascending=[False, False, False]
    )
    .drop_duplicates(
        subset=["trial"],
        keep="first"
    )
    .reset_index(drop=True)
)

print("\n" + "=" * 70)

print("RANDOM FOREST THRESHOLD OPTIMIZATION COMPLETED")

print(
    "Total runtime (minutes):",
    round(
        (time.time() - start_time) / 60,
        2
    )
)

print("=" * 70)

display(
    rf_final_comparison[[
        "trial",
        "num_trees",
        "max_depth",
        "min_instances_per_node",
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
