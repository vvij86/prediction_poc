# ============================================================
# CELL 31 - LOGISTIC REGRESSION THRESHOLD OPTIMIZATION
# 3-month prediction horizon
# Self-contained / cluster restart safe
# ============================================================

import time
import mlflow
import mlflow.spark
import pandas as pd

from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

start_time = time.time()

client = MlflowClient()

EXPERIMENT_ID = "1074067138973232"

TARGET_COLUMN = "target_churn_3m"

KEY_COLUMNS = ["account_id", "as_of_date"]

EXPECTED_VALIDATION_ROWS = 1750292
EXPECTED_VALIDATION_POSITIVES = 67610

print("=" * 70)
print("LOGISTIC REGRESSION THRESHOLD OPTIMIZATION")
print("=" * 70)


# ============================================================
# 1. Identify existing MLflow runs
# ============================================================

run_names = {
    "original_baseline":
        "mrt_preliminary_baseline_logreg_3m_unweighted",

    "trial_01":
        "mrt_tuning_baseline_logreg_3m_unweighted_trial_01",

    "trial_02":
        "mrt_tuning_baseline_logreg_3m_unweighted_trial_02"
}

model_runs = {}

for trial, run_name in run_names.items():

    runs = client.search_runs(
        experiment_ids=[EXPERIMENT_ID],
        filter_string=(
            "attributes.status = 'FINISHED' "
            f"AND tags.`mlflow.runName` = '{run_name}'"
        )
    )

    assert len(runs) == 1, (
        f"Expected one finished run for {run_name}, "
        f"found {len(runs)}"
    )

    model_runs[trial] = runs[0]

    print(
        trial,
        "| Run ID:",
        runs[0].info.run_id
    )

baseline_run = model_runs["original_baseline"]

baseline_params = baseline_run.data.params

print("\nMLflow run identification: PASSED")


# ============================================================
# 2. Verify experiment and dataset consistency
# ============================================================

dataset_keys = [
    (
        "feature_source_table",
        "feature_source_version",
        29
    ),
    (
        "ground_truth_table",
        "ground_truth_table_version",
        3
    ),
    (
        "temporal_split_table",
        "temporal_split_table_version",
        0
    )
]

for trial, run in model_runs.items():

    params = run.data.params

    assert params["class_weighting"] == "unweighted"

    assert str(params["smoke_test"]).lower() == "false"

    for table_key, version_key, expected in dataset_keys:

        assert (
            params[table_key]
            == baseline_params[table_key]
        ), f"{trial}: Dataset mismatch"

        assert int(params[version_key]) == expected, (
            f"{trial}: Dataset version mismatch"
        )

    print(f"{trial}: Dataset verification PASSED")

print("\nAll models use consistent dataset versions")


# ============================================================
# 3. Load original pinned datasets
# ============================================================

features = (
    spark.read
    .format("delta")
    .option("versionAsOf", 29)
    .table(baseline_params["feature_source_table"])
)

ground_truth = (
    spark.read
    .format("delta")
    .option("versionAsOf", 3)
    .table(baseline_params["ground_truth_table"])
)

temporal_split = (
    spark.read
    .format("delta")
    .option("versionAsOf", 0)
    .table(baseline_params["temporal_split_table"])
)

print("\nPinned Delta datasets loaded")


# ============================================================
# 4. Identify temporal split columns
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
    "Unable to identify temporal split column"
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
# 5. Reconstruct original validation dataset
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
    .select(*KEY_COLUMNS)
)

validation_ground_truth = ground_truth.select(
    *KEY_COLUMNS,
    F.col(TARGET_COLUMN)
    .cast("double")
    .alias(TARGET_COLUMN)
)

validation_df = (
    features
    .drop(TARGET_COLUMN, "_split_label")
    .join(
        validation_assignment,
        KEY_COLUMNS,
        "inner"
    )
    .join(
        validation_ground_truth,
        KEY_COLUMNS,
        "inner"
    )
    .withColumn(
        "_split_label",
        F.col(TARGET_COLUMN)
    )
)

validation_keys = validation_df.select(
    *KEY_COLUMNS,
    "_split_label"
)


# ============================================================
# 6. Verify validation population
# ============================================================

population = validation_keys.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct(
        *KEY_COLUMNS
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
            | ~F.col("_split_label").isin(0, 1),
            1
        ).otherwise(0)
    ).alias("invalid_labels")

).first().asDict()

assert (
    population["total_rows"]
    == EXPECTED_VALIDATION_ROWS
)

assert (
    population["distinct_keys"]
    == EXPECTED_VALIDATION_ROWS
)

assert (
    population["actual_churn"]
    == EXPECTED_VALIDATION_POSITIVES
)

assert population["invalid_labels"] == 0

print("\nValidation rows:", population["total_rows"])
print("Actual churn:", population["actual_churn"])

print("Validation population verification: PASSED")


# ============================================================
# 7. Define threshold configurations
# ============================================================

threshold_grid = [
    0.001,
    0.005,
    0.010,
    0.015,
    0.020,
    0.025,
    0.030,
    0.035,
    0.040,
    0.045,
    0.050,
    0.075,
    0.100,
    0.150,
    0.200,
    0.250,
    0.300,
    0.350,
    0.400,
    0.450,
    0.500,
    0.550,
    0.600,
    0.650,
    0.700,
    0.750,
    0.800,
    0.850,
    0.900,
    0.950,
    0.990
]

print("\nThresholds per model:", len(threshold_grid))

print(
    "Total threshold configurations:",
    len(threshold_grid) * len(model_runs)
)

lr_threshold_results = []


# ============================================================
# 8. Score each saved model and evaluate thresholds
# ============================================================

for trial, run in model_runs.items():

    model_start = time.time()

    run_id = run.info.run_id

    params = run.data.params

    metrics = run.data.metrics

    print("\n" + "=" * 70)
    print("Evaluating:", trial)
    print("Run ID:", run_id)
    print("=" * 70)

    loaded_model = mlflow.spark.load_model(
        f"runs:/{run_id}/pipeline_model"
    )

    scored_df = (
        loaded_model
        .transform(
            validation_df.drop(
                TARGET_COLUMN,
                "_split_label"
            )
        )
        .select(
            *KEY_COLUMNS,
            vector_to_array(
                F.col("probability")
            )[1].alias("churn_score")
        )
        .join(
            validation_keys,
            KEY_COLUMNS,
            "inner"
        )
    )

    score = F.col("churn_score")

    label = F.col("_split_label")

    aggregations = [

        F.count("*").alias("total_rows"),

        F.countDistinct(
            *KEY_COLUMNS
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
        ).alias("invalid_scores"),

        F.min(score).alias("min_score"),

        F.max(score).alias("max_score")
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

    total_rows = int(result["total_rows"])

    actual_churn = int(result["actual_churn"])

    actual_non_churn = total_rows - actual_churn

    assert total_rows == EXPECTED_VALIDATION_ROWS

    assert (
        result["distinct_keys"]
        == EXPECTED_VALIDATION_ROWS
    )

    assert (
        actual_churn
        == EXPECTED_VALIDATION_POSITIVES
    )

    assert result["invalid_scores"] == 0

    print(
        "Score range:",
        result["min_score"],
        result["max_score"]
    )


    # ========================================================
    # 9. Verify default threshold against MLflow metrics
    # ========================================================

    default_threshold = float(
        params["classification_threshold"]
    )

    assert default_threshold == 0.5

    default_index = threshold_grid.index(
        default_threshold
    )

    default_tp = int(
        result[f"tp_{default_index}"]
    )

    default_fp = int(
        result[f"fp_{default_index}"]
    )

    default_fn = actual_churn - default_tp

    default_tn = actual_non_churn - default_fp

    assert default_tp == int(metrics["confusion_tp"])

    assert default_fp == int(metrics["confusion_fp"])

    assert default_fn == int(metrics["confusion_fn"])

    assert default_tn == int(metrics["confusion_tn"])

    print("Default threshold verification: PASSED")


    # Verify original baseline against earlier comparison

    if trial == "original_baseline":

        baseline_index = threshold_grid.index(0.2)

        assert int(
            result[f"tp_{baseline_index}"]
        ) == 33533

        assert int(
            result[f"fp_{baseline_index}"]
        ) == 6437

        print(
            "Original baseline threshold 0.2 "
            "verification: PASSED"
        )


    # ========================================================
    # 10. Calculate metrics for each threshold
    # ========================================================

    for i, threshold in enumerate(threshold_grid):

        tp = int(result[f"tp_{i}"])

        fp = int(result[f"fp_{i}"])

        fn = actual_churn - tp

        tn = actual_non_churn - fp

        precision = (
            tp / (tp + fp)
            if (tp + fp) > 0
            else 0.0
        )

        recall = tp / actual_churn

        f1 = (
            2 * precision * recall
            / (precision + recall)
            if (precision + recall) > 0
            else 0.0
        )

        accuracy = (tp + tn) / total_rows

        predicted_churn = tp + fp

        predicted_churn_pct = (
            predicted_churn / total_rows
        ) * 100

        lr_threshold_results.append({

            "trial": trial,

            "algorithm": "Logistic Regression",

            "class_weighting": "unweighted",

            "reg_param": float(params["reg_param"]),

            "elastic_net_param": float(
                params["elastic_net_param"]
            ),

            "max_iter": int(params["max_iter"]),

            "run_id": run_id,

            "threshold": threshold,

            "roc_auc": float(metrics["roc_auc"]),

            "pr_auc": float(metrics["pr_auc"]),

            "precision": precision,

            "recall": recall,

            "f1": f1,

            "accuracy": accuracy,

            "tp": tp,

            "fp": fp,

            "tn": tn,

            "fn": fn,

            "predicted_churn": predicted_churn,

            "predicted_churn_pct":
                predicted_churn_pct,

            "baseline_verified": True

        })

    elapsed_minutes = (
        time.time() - model_start
    ) / 60

    print("Completed:", trial)

    print(
        "Runtime (minutes):",
        round(elapsed_minutes, 2)
    )

    del loaded_model
    del scored_df


# ============================================================
# 11. Consolidate all threshold results
# ============================================================

lr_tuned_threshold_df = pd.DataFrame(
    lr_threshold_results
)

assert len(lr_tuned_threshold_df) == (
    len(threshold_grid) * len(model_runs)
)

print(
    "\nTotal threshold configurations:",
    len(lr_tuned_threshold_df)
)


# ============================================================
# 12. Select best F1 threshold for each model
# ============================================================

lr_final_comparison = (

    lr_tuned_threshold_df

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
print("LOGISTIC REGRESSION THRESHOLD OPTIMIZATION COMPLETED")
print("=" * 70)

print(
    "Total runtime (minutes):",
    round(
        (time.time() - start_time) / 60,
        2
    )
)

display(

    lr_final_comparison[[
        "trial",
        "reg_param",
        "elastic_net_param",
        "max_iter",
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
