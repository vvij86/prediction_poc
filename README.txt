# CELL 49B
# Corrected pipeline input and leakage precheck
# No model retraining
# No TEST scoring
# No table writes

import time
import re
import mlflow
import mlflow.spark

from pyspark.sql import functions as F
from mlflow.tracking import MlflowClient

start_time = time.time()

client = MlflowClient()

RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

MODEL_URI = (
    f"runs:/{RUN_ID}/rf_optuna_full_pipeline"
)

run = client.get_run(RUN_ID)

params = run.data.params

FEATURE_TABLE = params["feature_source_table"]

SPLIT_TABLE = params["temporal_split_table"]

GROUND_TRUTH_TABLE = params["ground_truth_table"]

EXPECTED_VERSIONS = {

    FEATURE_TABLE: 31,

    SPLIT_TABLE: 0,

    GROUND_TRUTH_TABLE: 3
}

# --------------------------------------------------
# 1. Verify dataset versions
# --------------------------------------------------

for table_name, expected in EXPECTED_VERSIONS.items():

    current = int(

        spark.sql(
            f"DESCRIBE HISTORY {table_name} LIMIT 1"
        ).first()["version"]
    )

    assert current == expected, (
        f"Dataset version mismatch: {table_name}"
    )

    print(
        table_name,
        "| Version:",
        current,
        "| PASSED"
    )

# --------------------------------------------------
# 2. Load saved pipeline
# --------------------------------------------------

selected_pipeline = mlflow.spark.load_model(
    MODEL_URI
)

assert len(selected_pipeline.stages) == 6

estimator = selected_pipeline.stages[-1]

assert estimator.numFeatures == 546

print("\nSaved pipeline loading: PASSED")

features = spark.read.table(FEATURE_TABLE)

# --------------------------------------------------
# 3. Remove outcome and target columns from input
# --------------------------------------------------

excluded_columns = [

    name for name in features.columns

    if (

        name.lower().startswith("target_")

        or name.lower().startswith("label_")

        or name.lower() == "label"

        or name.lower() in {
            "_evaluation_split",
            "_split_label",
            "split_type"
        }
    )
]

raw_features = features.drop(*excluded_columns)

print("\nExcluded target/split columns:")

print(excluded_columns)

# Empty dataframe for schema-only verification

probe = raw_features.limit(0)

raw_columns = set(probe.columns)

all_stage_details = []

declared_raw_inputs = set()

generated_columns = set()

# --------------------------------------------------
# 4. Apply pipeline stages in correct sequence
# --------------------------------------------------

for index, stage in enumerate(

    selected_pipeline.stages
):

    stage_name = stage.__class__.__name__

    stage_params = {

        param.name: value

        for param, value
        in stage.extractParamMap().items()
    }

    columns_before = set(probe.columns)

    inputs = []

    # Handle single-input and multi-input stages

    for key in ["inputCol", "featuresCol"]:

        value = stage_params.get(key)

        if isinstance(value, str):

            inputs.append(value)

    values = stage_params.get("inputCols", [])

    if isinstance(values, (list, tuple)):

        inputs.extend(values)

    inputs = list(dict.fromkeys(inputs))

    missing_inputs = sorted(

        set(inputs) - columns_before
    )

    print("\nStage:", index + 1, stage_name)

    print("Declared inputs:", len(inputs))

    print("Missing inputs:", missing_inputs)

    assert not missing_inputs, (
        f"Missing inputs at stage {stage_name}"
    )

    declared_raw_inputs.update(
        set(inputs) & raw_columns
    )

    if stage_name == "SQLTransformer":

        sql_statement = stage.getStatement()

        print("\n=== SAVED SQL TRANSFORMER ===")

        print(sql_statement)

    # Apply transformation to empty input.
    # Only schema is being verified.

    probe = stage.transform(probe)

    columns_after = set(probe.columns)

    newly_generated = sorted(

        columns_after - columns_before
    )

    generated_columns.update(newly_generated)

    print(
        "Generated columns:",
        len(newly_generated)
    )

    print("Stage verification: PASSED")

    all_stage_details.append({

        "stage_number": index + 1,

        "stage_type": stage_name,

        "declared_inputs": len(inputs),

        "generated_columns": len(newly_generated),

        "missing_inputs": len(missing_inputs)
    })

print("\n=== PIPELINE VERIFICATION SUMMARY ===")

display(

    spark.createDataFrame(all_stage_details)
)

# --------------------------------------------------
# 5. Verify generated missing indicators
# --------------------------------------------------

missing_indicator_columns = sorted(

    name for name in generated_columns

    if name.endswith("__missing_ind")
)

missing_indicator_sources = sorted(

    name.removesuffix("__missing_ind")

    for name in missing_indicator_columns
)

unresolved_indicator_sources = sorted(

    set(missing_indicator_sources)
    - raw_columns
)

print("\n=== MISSING INDICATOR VERIFICATION ===")

print(
    "Generated missing indicators:",
    len(missing_indicator_columns)
)

print(
    "Unresolved indicator source columns:",
    unresolved_indicator_sources
)

assert not unresolved_indicator_sources, (
    "Missing indicator source verification failed"
)

# --------------------------------------------------
# 6. Preliminary raw feature leakage screening
# --------------------------------------------------

raw_model_inputs = sorted(

    declared_raw_inputs

    | (

        set(missing_indicator_sources)

        & raw_columns
    )
)

direct_leakage_candidates = []

review_candidates = []

for name in raw_model_inputs:

    lower = name.lower()

    if (

        lower in {
            "account_id",
            "member_id",
            "as_of_date",
            "label",
            "reportingdate",
            "reporting_date"
        }

        or lower.startswith("target_")

        or lower.startswith("label_")

        or re.search(
            r"future|outcome|post_asof|post_as_of",
            lower
        )
    ):

        direct_leakage_candidates.append(name)

    elif re.search(

        r"exit|closure|full_rollover|"
        r"death|churn|internal_transfer|audit_",

        lower
    ):

        review_candidates.append(name)

print("\n=== RAW MODEL INPUT FEATURES ===")

print("Raw input count:", len(raw_model_inputs))

for name in raw_model_inputs:

    print(name)

print("\nDirect leakage / identifier candidates:")

print(direct_leakage_candidates)

print("\nFeatures requiring manual review:")

print(review_candidates)

# --------------------------------------------------
# 7. Verify actual stored outcome-window metadata
# --------------------------------------------------

split_df = spark.read.table(SPLIT_TABLE)

required_split_columns = [

    "split_type",

    "as_of_date",

    "target_outcome_start_date",

    "target_outcome_end_date_3m",

    "source_coverage_end_date",

    "is_outcome_observable",

    "is_supervised_split"
]

missing_split_columns = sorted(

    set(required_split_columns)
    - set(split_df.columns)
)

assert not missing_split_columns, (
    f"Missing split metadata: {missing_split_columns}"
)

supervised_df = split_df.withColumn(

    "_split",

    F.upper(F.trim(F.col("split_type")))
).filter(

    F.col("_split").isin(
        "TRAIN",
        "VALIDATION",
        "TEST"
    )
)

def invalid_count(condition, name):

    return F.sum(

        F.when(

            F.coalesce(condition, F.lit(True)),

            1

        ).otherwise(0)

    ).alias(name)


outcome_summary = (

    supervised_df

    .groupBy("_split")

    .agg(

        F.count("*").alias("row_count"),

        F.min("as_of_date").alias(
            "first_snapshot"
        ),

        F.max("as_of_date").alias(
            "last_snapshot"
        ),

        F.min("target_outcome_start_date").alias(
            "first_outcome_start"
        ),

        F.max("target_outcome_end_date_3m").alias(
            "last_outcome_end"
        ),

        F.min("source_coverage_end_date").alias(
            "minimum_source_coverage"
        ),

        invalid_count(

            F.to_date("target_outcome_start_date")
            <= F.to_date("as_of_date"),

            "invalid_outcome_start_rows"
        ),

        invalid_count(

            F.to_date("target_outcome_end_date_3m")
            < F.to_date("target_outcome_start_date"),

            "invalid_outcome_end_rows"
        ),

        invalid_count(

            F.to_date("target_outcome_end_date_3m")
            <= F.to_date("as_of_date"),

            "invalid_snapshot_end_rows"
        ),

        invalid_count(

            F.to_date("source_coverage_end_date")
            < F.to_date("target_outcome_end_date_3m"),

            "incomplete_outcome_coverage_rows"
        ),

        invalid_count(

            ~F.col(
                "is_outcome_observable"
            ).cast("boolean"),

            "unobservable_outcome_rows"
        ),

        invalid_count(

            ~F.col(
                "is_supervised_split"
            ).cast("boolean"),

            "invalid_supervised_split_rows"
        )
    )
)

print("\n=== ACTUAL OUTCOME WINDOW AND COVERAGE ===")

outcome_rows = outcome_summary.collect()

display(

    spark.createDataFrame(

        outcome_rows,

        schema=outcome_summary.schema
    )
)

summary_by_split = {

    row["_split"]: row.asDict()

    for row in outcome_rows
}

expected_counts = {

    "TRAIN": 8298008,

    "VALIDATION": 1750292,

    "TEST": 1689119
}

for split_name, expected in expected_counts.items():

    assert split_name in summary_by_split

    assert (

        summary_by_split[split_name]["row_count"]

        == expected
    )

train_validation_separated = (

    summary_by_split["TRAIN"]["last_outcome_end"]

    < summary_by_split["VALIDATION"]["first_snapshot"]
)

validation_test_separated = (

    summary_by_split["VALIDATION"]["last_outcome_end"]

    < summary_by_split["TEST"]["first_snapshot"]
)

invalid_fields = [

    "invalid_outcome_start_rows",

    "invalid_outcome_end_rows",

    "invalid_snapshot_end_rows",

    "incomplete_outcome_coverage_rows",

    "unobservable_outcome_rows",

    "invalid_supervised_split_rows"
]

outcome_metadata_passed = all(

    row[field] == 0

    for row in outcome_rows

    for field in invalid_fields
)

assert train_validation_separated, (
    "TRAIN / VALIDATION outcome overlap"
)

assert validation_test_separated, (
    "VALIDATION / TEST outcome overlap"
)

# --------------------------------------------------
# 8. Verify final model output schema
# --------------------------------------------------

probability_column = estimator.getProbabilityCol()

assert probability_column in probe.columns

print("\nProbability output column:")

print(probability_column)

print("Full scoring schema verification: PASSED")

# --------------------------------------------------
# 9. Recheck table versions
# --------------------------------------------------

for table_name, expected in EXPECTED_VERSIONS.items():

    current = int(

        spark.sql(

            f"DESCRIBE HISTORY {table_name} LIMIT 1"

        ).first()["version"]
    )

    assert current == expected

# --------------------------------------------------
# 10. Final summary
# --------------------------------------------------

print("\n" + "=" * 80)

print("CORRECTED PIPELINE PRECHECK COMPLETED")

print("=" * 80)

print("All pipeline stages: PASSED")

print("Missing model input columns: 0")

print("Model vector dimension: 546")

print("Model scoring schema: PASSED")

print("Temporal population verification: PASSED")

print(
    "TRAIN / VALIDATION outcome separation:",
    train_validation_separated
)

print(
    "VALIDATION / TEST outcome separation:",
    validation_test_separated
)

print(
    "Outcome metadata verification:",
    outcome_metadata_passed
)

print(
    "Direct leakage candidates:",
    len(direct_leakage_candidates)
)

print(
    "Manual lineage review candidates:",
    len(review_candidates)
)

print("Full source-level leakage audit: PENDING")

print("Independent TEST scoring: NOT EXECUTED")

print("Models trained: 0")

print("Models registered: 0")

print("Tables modified: 0")

print(

    "Total runtime (minutes):",

    round((time.time() - start_time) / 60, 2)
)

print("=" * 80)

assert outcome_metadata_passed, (
    "Outcome metadata requires investigation"
)

assert not direct_leakage_candidates, (
    "Direct leakage candidates require investigation"
)
