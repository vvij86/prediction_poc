# CELL 49
# Temporal split and feature leakage precheck
# Read-only execution
# No retraining / no registration / no scoring

import time
import re
import calendar
import mlflow
import mlflow.spark

from pyspark.sql import functions as F
from mlflow.tracking import MlflowClient

start_time = time.time()

client = MlflowClient()

SELECTED_RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

MODEL_URI = (
    f"runs:/{SELECTED_RUN_ID}/rf_optuna_full_pipeline"
)

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

run = client.get_run(SELECTED_RUN_ID)
params = run.data.params

FEATURE_TABLE = params["feature_source_table"]
GROUND_TRUTH_TABLE = params["ground_truth_table"]
SPLIT_TABLE = params["temporal_split_table"]

EXPECTED_VERSIONS = {
    FEATURE_TABLE: 31,
    GROUND_TRUTH_TABLE: 3,
    SPLIT_TABLE: 0
}

# --------------------------------------------------
# 1. Verify current dataset versions
# --------------------------------------------------

def get_current_version(table_name):

    return int(
        spark.sql(
            f"DESCRIBE HISTORY {table_name} LIMIT 1"
        ).first()["version"]
    )


print("=== CURRENT DATASET VERSION VERIFICATION ===")

for table_name, expected in EXPECTED_VERSIONS.items():

    current = get_current_version(table_name)

    print("\nTable:", table_name)
    print("Expected version:", expected)
    print("Current version:", current)

    assert current == expected, (
        f"Dataset version changed: {table_name}"
    )

    print("Verification: PASSED")

# --------------------------------------------------
# 2. Read source schemas
# --------------------------------------------------

features = spark.read.table(FEATURE_TABLE)

ground_truth = spark.read.table(GROUND_TRUTH_TABLE)

temporal_split = spark.read.table(SPLIT_TABLE)

for df in [features, ground_truth, temporal_split]:

    assert all(
        key in df.columns for key in KEY_COLUMNS
    )

assert TARGET_COLUMN in ground_truth.columns

print("\n=== SOURCE SCHEMA VERIFICATION ===")

print("Feature table columns:", len(features.columns))
print("Ground truth columns:", len(ground_truth.columns))
print("Temporal split columns:", temporal_split.columns)

# --------------------------------------------------
# 3. Resolve 3-month temporal split
# --------------------------------------------------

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

horizon_candidates = [
    "horizon_months",
    "prediction_horizon_months",
    "target_horizon_months",
    "prediction_horizon",
    "horizon",
    "target_column"
]

split_column = next(
    (
        col for col in split_candidates
        if col in temporal_split.columns
    ),
    None
)

horizon_column = next(
    (
        col for col in horizon_candidates
        if col in temporal_split.columns
    ),
    None
)

assert split_column is not None, (
    "Temporal split column not found"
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

split_assignment = split_assignment.select(

    F.col("account_id"),

    F.to_date("as_of_date").alias("as_of_date"),

    F.upper(
        F.trim(F.col(split_column).cast("string"))
    ).alias("_evaluation_split")
)

print("\n=== TEMPORAL SPLIT IDENTIFICATION ===")

print("Split column:", split_column)
print("Horizon column:", horizon_column)

# --------------------------------------------------
# 4. Inspect temporal snapshot assignments
# --------------------------------------------------

snapshot_summary = (

    split_assignment

    .groupBy(
        "_evaluation_split",
        "as_of_date"
    )

    .agg(
        F.count("*").alias("assignment_rows")
    )

    .orderBy(
        "as_of_date",
        "_evaluation_split"
    )
)

# Only aggregated snapshot metadata is collected.

snapshot_rows = snapshot_summary.limit(10001).collect()

assert len(snapshot_rows) <= 10000, (
    "Unexpected number of snapshot groups"
)

assert snapshot_rows, "No temporal assignments found"

snapshot_summary_local = spark.createDataFrame(
    snapshot_rows,
    schema=snapshot_summary.schema
)

print("\n=== TEMPORAL SNAPSHOT DETAILS ===")

display(
    snapshot_summary_local.orderBy(
        "as_of_date",
        "_evaluation_split"
    )
)

split_summary = (

    snapshot_summary_local

    .groupBy("_evaluation_split")

    .agg(

        F.min("as_of_date").alias(
            "first_snapshot"
        ),

        F.max("as_of_date").alias(
            "last_snapshot"
        ),

        F.countDistinct("as_of_date").alias(
            "snapshot_count"
        ),

        F.sum("assignment_rows").alias(
            "assignment_rows"
        )
    )

    .orderBy("first_snapshot")
)

print("\n=== TEMPORAL POPULATION SUMMARY ===")

display(split_summary)

split_info = {
    row["_evaluation_split"]: row.asDict()
    for row in split_summary.collect()
}

assert "TRAIN" in split_info
assert "VALIDATION" in split_info

assert all(
    row["as_of_date"] is not None
    and row["_evaluation_split"] is not None
    for row in snapshot_rows
), "Null temporal assignment detected"

train_end = split_info["TRAIN"]["last_snapshot"]

validation_start = (
    split_info["VALIDATION"]["first_snapshot"]
)

validation_end = (
    split_info["VALIDATION"]["last_snapshot"]
)

test_available = "TEST" in split_info

assert train_end < validation_start, (
    "TRAIN and VALIDATION temporal overlap detected"
)

print("\n=== TEMPORAL ORDER VERIFICATION ===")

print("Last TRAIN snapshot:", train_end)

print(
    "First VALIDATION snapshot:",
    validation_start
)

print("Last VALIDATION snapshot:", validation_end)

print("TRAIN / VALIDATION order: PASSED")

if test_available:

    test_start = split_info["TEST"]["first_snapshot"]

    test_end = split_info["TEST"]["last_snapshot"]

    print("First TEST snapshot:", test_start)
    print("Last TEST snapshot:", test_end)

    assert validation_end < test_start, (
        "VALIDATION and TEST temporal overlap detected"
    )

    print("VALIDATION / TEST order: PASSED")

else:

    print("Internal TEST split: NOT FOUND")
    print("Reserved QA must not be substituted automatically")

# --------------------------------------------------
# 5. Check three-month outcome window separation
# --------------------------------------------------

def add_months_python(source_date, months):

    month_index = (
        source_date.year * 12
        + source_date.month - 1
        + months
    )

    year, month = divmod(month_index, 12)

    month += 1

    day = min(
        source_date.day,
        calendar.monthrange(year, month)[1]
    )

    return source_date.replace(
        year=year,
        month=month,
        day=day
    )


train_outcome_end = add_months_python(
    train_end, 3
)

validation_outcome_end = add_months_python(
    validation_end, 3
)

train_validation_window_separated = (
    train_outcome_end <= validation_start
)

print("\n=== OUTCOME WINDOW SEPARATION ===")

print("Last TRAIN outcome end:", train_outcome_end)

print("First VALIDATION snapshot:", validation_start)

print(
    "TRAIN / VALIDATION outcome window separation:",
    train_validation_window_separated
)

if test_available:

    validation_test_window_separated = (
        validation_outcome_end <= test_start
    )

    print(
        "Last VALIDATION outcome end:",
        validation_outcome_end
    )

    print("First TEST snapshot:", test_start)

    print(
        "VALIDATION / TEST outcome window separation:",
        validation_test_window_separated
    )

# --------------------------------------------------
# 6. Reload selected model
# --------------------------------------------------

print("\n=== SAVED MODEL PIPELINE INSPECTION ===")

selected_pipeline = mlflow.spark.load_model(
    MODEL_URI
)

print("Pipeline loading: PASSED")

print("Pipeline stages:", len(selected_pipeline.stages))

estimator = selected_pipeline.stages[-1]

print(
    "Estimator:",
    estimator.__class__.__name__
)

print(
    "Model feature dimension:",
    estimator.numFeatures
)

assert estimator.numFeatures == 546

# --------------------------------------------------
# 7. Identify declared model input features
# --------------------------------------------------

produced_columns = set()

required_input_columns = set()

manual_review_stages = []

stage_details = []

for idx, stage in enumerate(selected_pipeline.stages):

    stage_params = {
        param.name: value
        for param, value
        in stage.extractParamMap().items()
    }

    stage_inputs = []

    stage_outputs = []

    for key in ["inputCol", "featuresCol"]:

        value = stage_params.get(key)

        if isinstance(value, str):

            stage_inputs.append(value)

    for key in ["inputCols"]:

        value = stage_params.get(key)

        if isinstance(value, (list, tuple)):

            stage_inputs.extend(value)

    for key in [
        "outputCol",
        "predictionCol",
        "probabilityCol",
        "rawPredictionCol"
    ]:

        value = stage_params.get(key)

        if isinstance(value, str):

            stage_outputs.append(value)

    value = stage_params.get("outputCols")

    if isinstance(value, (list, tuple)):

        stage_outputs.extend(value)

    for col_name in stage_inputs:

        if col_name not in produced_columns:

            required_input_columns.add(col_name)

    produced_columns.update(stage_outputs)

    if not stage_inputs or "statement" in stage_params:

        manual_review_stages.append(
            stage.__class__.__name__
        )

    stage_details.append({

        "stage_number": idx + 1,

        "stage_type": stage.__class__.__name__,

        "input_count": len(stage_inputs),

        "output_count": len(stage_outputs)
    })

display(
    spark.createDataFrame(stage_details)
)

required_input_columns = sorted(
    required_input_columns
)

missing_input_columns = sorted(
    set(required_input_columns)
    - set(features.columns)
)

print("\n=== MODEL INPUT FEATURE VERIFICATION ===")

print(
    "Declared raw input columns:",
    len(required_input_columns)
)

print(
    "Missing declared input columns:",
    missing_input_columns
)

print(
    "Stages requiring manual lineage review:",
    manual_review_stages
)

assert not missing_input_columns, (
    "Missing required model inputs"
)

# --------------------------------------------------
# 8. Preliminary leakage screening
# --------------------------------------------------

direct_leakage_candidates = []

review_candidates = []

for col_name in required_input_columns:

    name = col_name.lower()

    if (

        name in {
            "account_id",
            "member_id",
            "as_of_date",
            "label",
            "target_churn_3m"
        }

        or name.startswith("target_")

        or name.startswith("label_")

        or re.search(
            r"future|post_asof|post_as_of|outcome",
            name
        )
    ):

        direct_leakage_candidates.append(col_name)

    elif re.search(

        r"exit|closure|full_rollover|death|"
        r"reporting_date|reportingdate|"
        r"internal_transfer|churn|audit_",

        name
    ):

        review_candidates.append(col_name)

print("\n=== RAW MODEL INPUT FEATURES ===")

for name in required_input_columns:

    print(name)

print("\n=== DIRECT LEAKAGE / IDENTIFIER CANDIDATES ===")

print(direct_leakage_candidates)

print("\n=== FEATURES REQUIRING POINT-IN-TIME REVIEW ===")

print(review_candidates)

print("\n=== SOURCE DATE / TIME COLUMNS ===")

for name, df in [

    ("FEATURES", features),

    ("GROUND TRUTH", ground_truth)
]:

    print(

        name,

        [
            (field.name, field.dataType.simpleString())
            for field in df.schema.fields
            if re.search(
                r"date|timestamp|outcome|cutoff|"
                r"horizon|matur|coverage",
                field.name.lower()
            )
        ]
    )

# --------------------------------------------------
# 9. Recheck current versions
# --------------------------------------------------

for table_name, expected in EXPECTED_VERSIONS.items():

    assert get_current_version(table_name) == expected

# --------------------------------------------------
# 10. Summary
# --------------------------------------------------

print("\n" + "=" * 80)

print("TEMPORAL AND LEAKAGE PRECHECK COMPLETED")

print("=" * 80)

print("Dataset version verification: PASSED")

print("Saved model loading: PASSED")

print("Declared model input verification: PASSED")

print("Internal TEST available:", test_available)

print(
    "Direct leakage candidates:",
    len(direct_leakage_candidates)
)

print(
    "Features requiring review:",
    len(review_candidates)
)

print(
    "Full point-in-time leakage audit:",
    "PENDING"
)

print("Independent TEST scoring: NOT EXECUTED")

print("Models trained: 0")

print("Models registered: 0")

print("Tables modified: 0")

print(
    "Total runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)

print("=" * 80)
