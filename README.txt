# ============================================================
# CELL 36 - DATASET VERSION EQUIVALENCE VERIFICATION
# Handles VACUUM-related time travel restriction
# Read-only / no retraining
# ============================================================

import time
import mlflow
import mlflow.spark

from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

start_time = time.time()

client = MlflowClient()

EXPERIMENT_ID = "1074067138973232"

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

print("=" * 70)
print("DATASET VERSION EQUIVALENCE VERIFICATION")
print("=" * 70)

# ============================================================
# 1. Retrieve original Random Forest baseline
# ============================================================

runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        "attributes.status = 'FINISHED' "
        "AND tags.`mlflow.runName` = "
        "'mrt_preliminary_random_forest_3m_unweighted'"
    )

)

assert len(runs) == 1

baseline_run = runs[0]

params = baseline_run.data.params

metrics = baseline_run.data.metrics

print("Original RF run ID:", baseline_run.info.run_id)

# ============================================================
# 2. Verify feature table maintenance history
# ============================================================

feature_table = params["feature_source_table"]

history_rows = (

    spark.sql(
        f"DESCRIBE HISTORY {feature_table}"
    )

    .filter(
        F.col("version") >= 29
    )

    .select(
        "version",
        "operation"
    )

    .collect()

)

history_operations = {

    int(row["version"]): row["operation"].upper()

    for row in history_rows

}

print("\nFeature table history:")

print(history_operations)

assert history_operations == {

    29: "OPTIMIZE",

    30: "VACUUM START",

    31: "VACUUM END"

}, "Unexpected changes detected in feature table history"

print("Maintenance-only history verification: PASSED")

# ============================================================
# 3. Verify current dataset versions
# ============================================================

dataset_specs = [

    (
        "Features",
        "feature_source_table",
        "feature_source_version",
        29,
        31
    ),

    (
        "Ground truth",
        "ground_truth_table",
        "ground_truth_table_version",
        3,
        3
    ),

    (
        "Temporal split",
        "temporal_split_table",
        "temporal_split_table_version",
        0,
        0
    )

]


def get_current_version(table_name):

    return int(

        spark.sql(
            f"DESCRIBE HISTORY {table_name} LIMIT 1"
        )

        .select("version")

        .first()["version"]

    )


datasets = {}

for (
    name,
    table_key,
    version_key,
    original_version,
    expected_version
) in dataset_specs:

    table_name = params[table_key]

    assert int(params[version_key]) == original_version

    current_version = get_current_version(
        table_name
    )

    assert current_version == expected_version, (
        f"Unexpected version change: {name}"
    )

    # Read current versions directly to avoid
    # historical time-travel retention restrictions.

    datasets[name] = spark.read.table(
        table_name
    )

    print(

        name,

        "| Original version:", original_version,

        "| Current version:", current_version,

        "| PASSED"

    )

features = datasets["Features"]

ground_truth = datasets["Ground truth"]

temporal_split = datasets["Temporal split"]

# ============================================================
# 4. Resolve temporal split columns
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

split_assignment = temporal_split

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

    split_assignment = split_assignment.filter(

        normalized_horizon.isin(

            "3",
            "3.0",
            "3m",
            "3month",
            "3months",
            "targetchurn3m"

        )

    )

split_assignment = (

    split_assignment

    .withColumn(

        "_evaluation_split",

        F.upper(
            F.trim(F.col(split_column))
        )

    )

    .filter(

        F.col("_evaluation_split").isin(
            "TRAIN",
            "VALIDATION"
        )

    )

    .select(
        *KEY_COLUMNS,
        "_evaluation_split"
    )

)

# ============================================================
# 5. Reconstruct training and validation populations
# ============================================================

joined_df = (

    features

    .drop(
        TARGET_COLUMN,
        "_split_label",
        "_evaluation_split"
    )

    .join(
        split_assignment,
        KEY_COLUMNS,
        "inner"
    )

    .join(

        ground_truth.select(

            *KEY_COLUMNS,

            F.col(TARGET_COLUMN)
            .cast("double")
            .alias(TARGET_COLUMN)

        ),

        KEY_COLUMNS,

        "inner"

    )

    .withColumn(

        "_split_label",

        F.col(TARGET_COLUMN)

    )

)

population_df = joined_df.groupBy(

    "_evaluation_split"

).agg(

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

)

population = {

    row["_evaluation_split"]: row.asDict()

    for row in population_df.collect()

}

print("\n=== POPULATION VERIFICATION ===")

expected_population = {

    "TRAIN": (8298008, 211074),

    "VALIDATION": (1750292, 67610)

}

for split, (expected_rows, expected_churn) in (

    expected_population.items()

):

    row = population[split]

    assert row["total_rows"] == expected_rows

    assert row["distinct_keys"] == expected_rows

    assert row["actual_churn"] == expected_churn

    assert row["invalid_labels"] == 0

    print(
        split,
        "| Rows:", row["total_rows"],
        "| Actual churn:", row["actual_churn"],
        "| PASSED"
    )

# ============================================================
# 6. Load original Random Forest pipeline
# ============================================================

rf_baseline_model = mlflow.spark.load_model(

    f"runs:/{baseline_run.info.run_id}/pipeline_model"

)

print("\n=== SAVED PIPELINE STAGES ===")

for i, stage in enumerate(
    rf_baseline_model.stages
):

    print(
        i,
        "|",
        type(stage).__name__
    )

rf_classifier = rf_baseline_model.stages[-1]

assert (

    type(rf_classifier).__name__

    == "RandomForestClassificationModel"

)

assert rf_classifier.numFeatures == 546

print("Feature dimension:", rf_classifier.numFeatures)

print("Features column:", rf_classifier.getFeaturesCol())

print("Label column:", rf_classifier.getLabelCol())

# ============================================================
# 7. Reproduce original validation predictions
# ============================================================

validation_df = joined_df.filter(

    F.col("_evaluation_split") == "VALIDATION"

)

validation_keys = validation_df.select(

    *KEY_COLUMNS,

    "_split_label"

)

scored_df = (

    rf_baseline_model

    .transform(

        validation_df.drop(

            TARGET_COLUMN,

            "_split_label",

            "_evaluation_split"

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
    params["classification_threshold"]
)

result = scored_df.agg(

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

    F.sum(

        F.when(

            (score >= default_threshold)

            & (label == 1),

            1

        ).otherwise(0)

    ).alias("default_tp"),

    F.sum(

        F.when(

            (score >= default_threshold)

            & (label == 0),

            1

        ).otherwise(0)

    ).alias("default_fp"),

    F.sum(

        F.when(

            (score >= 0.05)

            & (label == 1),

            1

        ).otherwise(0)

    ).alias("optimized_tp"),

    F.sum(

        F.when(

            (score >= 0.05)

            & (label == 0),

            1

        ).otherwise(0)

    ).alias("optimized_fp")

).first().asDict()

assert result["total_rows"] == 1750292

assert result["distinct_keys"] == 1750292

assert result["actual_churn"] == 67610

assert result["invalid_scores"] == 0

# ============================================================
# 8. Verify original default-threshold metrics
# ============================================================

default_tp = int(result["default_tp"])

default_fp = int(result["default_fp"])

default_fn = 67610 - default_tp

default_tn = 1682682 - default_fp

assert default_tp == int(metrics["confusion_tp"])

assert default_fp == int(metrics["confusion_fp"])

assert default_fn == int(metrics["confusion_fn"])

assert default_tn == int(metrics["confusion_tn"])

print("\nDefault threshold verification: PASSED")

# ============================================================
# 9. Verify original optimized threshold results
# ============================================================

tp = int(result["optimized_tp"])

fp = int(result["optimized_fp"])

fn = 67610 - tp

tn = 1682682 - fp

print("\n=== BASELINE REPRODUCTION AT THRESHOLD 0.05 ===")

print("True positives:", tp)

print("False positives:", fp)

print("False negatives:", fn)

print("True negatives:", tn)

assert tp == 32601

assert fp == 49

assert fn == 35009

assert tn == 1682633

print("Original optimized threshold verification: PASSED")

# ============================================================
# 10. Recheck versions after scoring
# ============================================================

for (
    name,
    table_key,
    version_key,
    original_version,
    expected_version
) in dataset_specs:

    assert get_current_version(

        params[table_key]

    ) == expected_version, (
        f"Dataset changed during verification: {name}"
    )

# ============================================================
# 11. Final summary
# ============================================================

print("\n" + "=" * 70)

print("DATASET VERSION EQUIVALENCE CHECK PASSED")

print("=" * 70)

print("Original feature version: 29")

print("Verified current feature version: 31")

print("Ground truth version: 3")

print("Temporal split version: 0")

print("Training population: PASSED")

print("Validation population: PASSED")

print("Original RF predictions: PASSED")

print("Models retrained: 0")

print("Tables modified: 0")

print(

    "Total runtime (minutes):",

    round(
        (time.time() - start_time) / 60,
        2
    )

)
