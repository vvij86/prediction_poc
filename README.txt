# ============================================================
# CELL 32 - CONSOLIDATED RECALL-FOCUSED MODEL COMPARISON
# 3-month prediction horizon
# Self-contained / cluster restart safe
# No model retraining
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

EXPECTED_ROWS = 1750292
EXPECTED_POSITIVES = 67610
EXPECTED_NEGATIVES = EXPECTED_ROWS - EXPECTED_POSITIVES

print("=" * 70)
print("CONSOLIDATED RECALL-FOCUSED MODEL COMPARISON")
print("=" * 70)


# ============================================================
# 1. Define model candidates
# ============================================================

model_specs = []

model_prefixes = {
    "Logistic Regression": "baseline_logreg",
    "Random Forest": "random_forest",
    "XGBoost": "xgboost"
}

for algorithm, prefix in model_prefixes.items():

    for weighting in ["unweighted", "balanced"]:

        model_specs.append({

            "algorithm": algorithm,

            "trial": "original_baseline",

            "class_weighting": weighting,

            "run_name": (
                f"mrt_preliminary_{prefix}_3m_{weighting}"
            )

        })

tuning_configs = [
    ("Logistic Regression", "baseline_logreg", "unweighted", 2),
    ("Random Forest", "random_forest", "unweighted", 3),
    ("XGBoost", "xgboost", "balanced", 3)
]

for algorithm, prefix, weighting, trial_count in tuning_configs:

    for i in range(1, trial_count + 1):

        trial = f"trial_{i:02d}"

        model_specs.append({

            "algorithm": algorithm,

            "trial": trial,

            "class_weighting": weighting,

            "run_name": (
                f"mrt_tuning_{prefix}_3m_"
                f"{weighting}_{trial}"
            )

        })

print("Total model candidates:", len(model_specs))


# ============================================================
# 2. Locate saved MLflow models
# ============================================================

for spec in model_specs:

    runs = client.search_runs(

        experiment_ids=[EXPERIMENT_ID],

        filter_string=(
            "attributes.status = 'FINISHED' "
            f"AND tags.`mlflow.runName` = '{spec['run_name']}'"
        )

    )

    assert len(runs) == 1, (
        f"Expected one finished run for "
        f"{spec['run_name']}, found {len(runs)}"
    )

    spec["run"] = runs[0]

    spec["run_id"] = runs[0].info.run_id

    spec["model_candidate"] = (
        f"{spec['algorithm']} | "
        f"{spec['class_weighting']} | "
        f"{spec['trial']}"
    )

    print(
        spec["model_candidate"],
        "|",
        spec["run_id"]
    )

baseline_params = model_specs[0]["run"].data.params

print("\nMLflow run identification: PASSED")


# ============================================================
# 3. Verify dataset versions and model configuration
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

for spec in model_specs:

    params = spec["run"].data.params

    assert (
        params["class_weighting"]
        == spec["class_weighting"]
    )

    assert str(params["smoke_test"]).lower() == "false"

    for table_key, version_key, expected in dataset_keys:

        assert (
            params[table_key]
            == baseline_params[table_key]
        ), f"{spec['model_candidate']}: Table mismatch"

        assert int(params[version_key]) == expected, (
            f"{spec['model_candidate']}: Version mismatch"
        )

print("Dataset consistency verification: PASSED")


# ============================================================
# 4. Recover previously calculated threshold results
# ============================================================

cache_names = [

    "xgb_tuned_threshold_df",

    "rf_tuned_threshold_df",

    "lr_tuned_threshold_df"

]

cached_frames = []

required_columns = [
    "run_id",
    "threshold",
    "tp",
    "fp",
    "tn",
    "fn"
]

for cache_name in cache_names:

    existing_df = globals().get(cache_name)

    if (
        isinstance(existing_df, pd.DataFrame)
        and all(
            col in existing_df.columns
            for col in required_columns
        )
    ):

        cached_frames.append(
            existing_df[required_columns].copy()
        )

        print(
            "Recovered:",
            cache_name,
            "| Rows:",
            len(existing_df)
        )

    else:

        print(
            "Not available in current session:",
            cache_name
        )

cached_results = (

    pd.concat(
        cached_frames,
        ignore_index=True
    )

    if cached_frames

    else pd.DataFrame(
        columns=required_columns
    )

)

print(
    "\nPreviously available threshold rows:",
    len(cached_results)
)


# ============================================================
# 5. Verify confusion matrix against MLflow
# ============================================================

def verify_default_threshold(df, run):

    params = run.data.params

    metrics = run.data.metrics

    default_threshold = float(
        params["classification_threshold"]
    )

    default_rows = df[
        (
            df["threshold"] - default_threshold
        ).abs() < 1e-9
    ]

    if default_rows.empty:

        return False

    row = default_rows.iloc[0]

    return all([

        int(row["tp"]) == int(metrics["confusion_tp"]),

        int(row["fp"]) == int(metrics["confusion_fp"]),

        int(row["fn"]) == int(metrics["confusion_fn"]),

        int(row["tn"]) == int(metrics["confusion_tn"])

    ])


def validate_threshold_population(df):

    counts = df[["tp", "fp", "tn", "fn"]]

    if counts.isna().any().any():

        return False

    if (counts < 0).any().any():

        return False

    return all([

        (
            df["tp"] + df["fn"]
            == EXPECTED_POSITIVES
        ).all(),

        (
            df["fp"] + df["tn"]
            == EXPECTED_NEGATIVES
        ).all(),

        (
            df["tp"] + df["fp"]
            + df["tn"] + df["fn"]
            == EXPECTED_ROWS
        ).all()

    ])


# ============================================================
# 6. Identify reusable and missing model results
# ============================================================

reusable_results = {}

missing_specs = []

for spec in model_specs:

    model_df = cached_results[
        cached_results["run_id"]
        == spec["run_id"]
    ].copy()

    for col in ["threshold", "tp", "fp", "tn", "fn"]:

        model_df[col] = pd.to_numeric(
            model_df[col],
            errors="coerce"
        )

    model_df = model_df.drop_duplicates()

    cache_valid = (

        len(model_df) >= 20

        and not model_df["threshold"].isna().any()

        and not model_df["threshold"].duplicated().any()

        and validate_threshold_population(model_df)

        and verify_default_threshold(
            model_df,
            spec["run"]
        )

    )

    if cache_valid:

        reusable_results[spec["run_id"]] = model_df

    else:

        missing_specs.append(spec)

print("\nModels with reusable results:", len(reusable_results))

print("Models requiring scoring:", len(missing_specs))

print("No model training will be performed")


# ============================================================
# 7. Reconstruct pinned validation data only if necessary
# ============================================================

if missing_specs:

    features = (

        spark.read
        .format("delta")
        .option("versionAsOf", 29)
        .table(
            baseline_params["feature_source_table"]
        )

    )

    ground_truth = (

        spark.read
        .format("delta")
        .option("versionAsOf", 3)
        .table(
            baseline_params["ground_truth_table"]
        )

    )

    temporal_split = (

        spark.read
        .format("delta")
        .option("versionAsOf", 0)
        .table(
            baseline_params["temporal_split_table"]
        )

    )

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

    assert split_column is not None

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

    assert population["total_rows"] == EXPECTED_ROWS

    assert population["distinct_keys"] == EXPECTED_ROWS

    assert (
        population["actual_churn"]
        == EXPECTED_POSITIVES
    )

    assert population["invalid_labels"] == 0

    print("\nValidation population verification: PASSED")

    print("Validation rows:", population["total_rows"])

    print("Actual churn:", population["actual_churn"])


# ============================================================
# 8. Define threshold grid for missing model results
# ============================================================

base_thresholds = [

    0.001, 0.005, 0.010, 0.015, 0.020,
    0.025, 0.030, 0.035, 0.040, 0.045,
    0.050, 0.075, 0.100, 0.150, 0.200,
    0.250, 0.300, 0.350, 0.400, 0.450,
    0.500, 0.550, 0.600, 0.650, 0.700,
    0.750, 0.800, 0.850, 0.900, 0.950,
    0.990

]

additional_thresholds = [

    0.032, 0.033, 0.034, 0.036, 0.038,

    0.055, 0.060, 0.065, 0.070,

    0.080, 0.085, 0.090, 0.095,

    0.125, 0.175, 0.225, 0.275,

    0.825, 0.875, 0.925, 0.975

]

recovery_thresholds = sorted(
    set(base_thresholds + additional_thresholds)
)

print(
    "\nThresholds per recovered model:",
    len(recovery_thresholds)
)


# ============================================================
# 9. Score only models with missing threshold results
# ============================================================

for spec in missing_specs:

    model_start = time.time()

    run_id = spec["run_id"]

    run = spec["run"]

    print("\n" + "=" * 70)

    print("Scoring:", spec["model_candidate"])

    print("Run ID:", run_id)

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

    default_threshold = float(

        run.data.params["classification_threshold"]

    )

    threshold_grid = sorted(

        set(
            recovery_thresholds + [default_threshold]
        )

    )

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

    assert result["total_rows"] == EXPECTED_ROWS

    assert result["distinct_keys"] == EXPECTED_ROWS

    assert (
        result["actual_churn"]
        == EXPECTED_POSITIVES
    )

    assert result["invalid_scores"] == 0

    recovered_rows = []

    for i, threshold in enumerate(threshold_grid):

        tp = int(result[f"tp_{i}"])

        fp = int(result[f"fp_{i}"])

        fn = EXPECTED_POSITIVES - tp

        tn = EXPECTED_NEGATIVES - fp

        recovered_rows.append({

            "run_id": run_id,

            "threshold": threshold,

            "tp": tp,

            "fp": fp,

            "tn": tn,

            "fn": fn

        })

    recovered_df = pd.DataFrame(recovered_rows)

    assert validate_threshold_population(recovered_df)

    assert verify_default_threshold(

        recovered_df,

        run

    ), (
        f"Default threshold verification failed "
        f"for {spec['model_candidate']}"
    )

    reusable_results[run_id] = recovered_df

    print("Default threshold verification: PASSED")

    print("Completed:", spec["model_candidate"])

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
# 10. Consolidate all model threshold results
# ============================================================

consolidated_frames = []

for spec in model_specs:

    run_id = spec["run_id"]

    df = reusable_results[run_id].copy()

    metrics = spec["run"].data.metrics

    df["algorithm"] = spec["algorithm"]

    df["trial"] = spec["trial"]

    df["class_weighting"] = spec["class_weighting"]

    df["model_candidate"] = spec["model_candidate"]

    df["roc_auc"] = float(metrics["roc_auc"])

    df["pr_auc"] = float(metrics["pr_auc"])

    consolidated_frames.append(df)

consolidated_threshold_df = pd.concat(

    consolidated_frames,

    ignore_index=True

)

df = consolidated_threshold_df

assert df["run_id"].nunique() == len(model_specs)

assert validate_threshold_population(df)

print(

    "\nTotal models evaluated:",

    df["run_id"].nunique()

)

print(

    "Total threshold configurations:",

    len(df)

)


# ============================================================
# 11. Calculate classification and business metrics
# ============================================================

df["predicted_churn"] = df["tp"] + df["fp"]

df["predicted_churn_pct"] = (

    100 * df["predicted_churn"] / EXPECTED_ROWS

)

df["precision"] = (

    df["tp"]

    / df["predicted_churn"].replace(
        0,
        float("nan")
    )

).fillna(0)

df["recall"] = (

    df["tp"] / EXPECTED_POSITIVES

)

df["false_negative_rate"] = (

    df["fn"] / EXPECTED_POSITIVES

)

df["false_positive_rate"] = (

    df["fp"] / EXPECTED_NEGATIVES

)

df["accuracy"] = (

    (df["tp"] + df["tn"]) / EXPECTED_ROWS

)

df["f1"] = (

    2 * df["tp"]

    / (

        2 * df["tp"]
        + df["fp"]
        + df["fn"]

    ).replace(0, float("nan"))

).fillna(0)

# F2 emphasizes recall more than precision

df["f2"] = (

    5 * df["tp"]

    / (

        5 * df["tp"]
        + df["fp"]
        + 4 * df["fn"]

    ).replace(0, float("nan"))

).fillna(0)

df["total_errors"] = df["fp"] + df["fn"]

df["baseline_verified"] = True


# ============================================================
# 12. Define business selection scenarios
# ============================================================

scenario_results = []


def add_scenario(
    scenario,
    eligible_df,
    sort_columns
):

    if eligible_df.empty:

        print(
            "No eligible configuration:",
            scenario
        )

        return

    for algorithm in model_prefixes:

        algorithm_df = eligible_df[

            eligible_df["algorithm"] == algorithm

        ]

        if algorithm_df.empty:

            print(
                "Constraint not achieved:",
                scenario,
                "|",
                algorithm
            )

            continue

        best_row = (

            algorithm_df

            .sort_values(
                sort_columns,
                ascending=False
            )

            .iloc[0]

            .to_dict()

        )

        best_row["scenario"] = scenario

        scenario_results.append(best_row)


# Scenario 1 - Maximum F1

add_scenario(

    "01 - Maximum F1",

    df,

    ["f1", "recall", "precision"]

)


# Scenario 2 - Maximum F2

add_scenario(

    "02 - Maximum F2",

    df,

    ["f2", "recall", "precision"]

)


# Scenario 3 - Maximum recall at minimum precision

for i, min_precision in enumerate(

    [0.50, 0.60, 0.70, 0.80, 0.90],

    start=3

):

    eligible_df = df[

        (df["precision"] >= min_precision)

        & (df["predicted_churn"] > 0)

    ]

    add_scenario(

        (
            f"{i:02d} - Max recall at "
            f"{int(min_precision * 100)}% precision"
        ),

        eligible_df,

        ["recall", "precision", "f2"]

    )


# Scenario 4 - Maximum recall at campaign capacity limits

for i, max_campaign_pct in enumerate(

    [1, 2, 3, 5, 10],

    start=8

):

    eligible_df = df[

        (df["predicted_churn_pct"] <= max_campaign_pct)

        & (df["predicted_churn"] > 0)

    ]

    add_scenario(

        (
            f"{i:02d} - Max recall within "
            f"{max_campaign_pct}% campaign capacity"
        ),

        eligible_df,

        ["recall", "precision", "f2"]

    )


# ============================================================
# 13. Prepare algorithm-specific scenario comparison
# ============================================================

recall_focused_comparison_df = pd.DataFrame(
    scenario_results
)

recall_focused_comparison_df = (

    recall_focused_comparison_df

    .sort_values(

        ["scenario", "recall", "precision"],

        ascending=[True, False, False]

    )

    .reset_index(drop=True)

)


# ============================================================
# 14. Identify best overall model for each scenario
# ============================================================

winner_rows = []

for scenario, scenario_df in (

    recall_focused_comparison_df.groupby(
        "scenario",
        sort=True
    )

):

    if scenario.startswith("01"):

        sort_columns = [
            "f1",
            "recall",
            "precision"
        ]

    elif scenario.startswith("02"):

        sort_columns = [
            "f2",
            "recall",
            "precision"
        ]

    else:

        sort_columns = [
            "recall",
            "precision",
            "f2"
        ]

    winner_rows.append(

        scenario_df

        .sort_values(
            sort_columns,
            ascending=False
        )

        .iloc[0]

        .to_dict()

    )

scenario_winners_df = pd.DataFrame(winner_rows)


# ============================================================
# 15. Display best F2 configuration for every model
# ============================================================

best_f2_per_model_df = (

    df

    .sort_values(

        ["f2", "recall", "precision"],

        ascending=False

    )

    .drop_duplicates(
        subset=["run_id"],
        keep="first"
    )

    .reset_index(drop=True)

)

output_columns = [

    "algorithm",

    "trial",

    "class_weighting",

    "threshold",

    "pr_auc",

    "roc_auc",

    "precision",

    "recall",

    "f1",

    "f2",

    "tp",

    "fp",

    "fn",

    "predicted_churn",

    "predicted_churn_pct"

]

print("\n" + "=" * 70)
print("TABLE 1 - BEST F2 CONFIGURATION PER MODEL")
print("=" * 70)

display(

    best_f2_per_model_df[
        output_columns
    ].round(6)

)


# ============================================================
# 16. Display comparison across algorithms
# ============================================================

print("\n" + "=" * 70)
print("TABLE 2 - RECALL-FOCUSED ALGORITHM COMPARISON")
print("=" * 70)

display(

    recall_focused_comparison_df[

        ["scenario"] + output_columns

    ].round(6)

)


# ============================================================
# 17. Display overall scenario winners
# ============================================================

print("\n" + "=" * 70)
print("TABLE 3 - OVERALL WINNER FOR EACH SCENARIO")
print("=" * 70)

display(

    scenario_winners_df[

        ["scenario"] + output_columns

    ].round(6)

)


# ============================================================
# 18. Final completion summary
# ============================================================

print("\n" + "=" * 70)

print("CONSOLIDATED MODEL COMPARISON COMPLETED")

print("=" * 70)

print(
    "Total models:",
    df["run_id"].nunique()
)

print(
    "Models reused:",
    len(model_specs) - len(missing_specs)
)

print(
    "Models scored:",
    len(missing_specs)
)

print(
    "Models retrained:",
    0
)

print(
    "Total threshold configurations:",
    len(df)
)

print(
    "Validation population:",
    EXPECTED_ROWS
)

print(
    "Actual churn cases:",
    EXPECTED_POSITIVES
)

print(

    "Total runtime (minutes):",

    round(
        (time.time() - start_time) / 60,
        2
    )

)

print("=" * 70)
