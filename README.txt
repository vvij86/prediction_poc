# CELL 78
# DEV BATCH INPUT AND OUTPUT CONTRACT VERIFICATION
# READ ONLY

import time
import json
import mlflow

from mlflow.tracking import MlflowClient

from pyspark.sql import functions as F

start_time = time.time()


# =================================================
# 1. DEV BATCH CONFIGURATION
# =================================================

BATCH_ENVIRONMENT = "DEV"

BATCH_HORIZON_MONTHS = 3

BATCH_THRESHOLD = 0.64

BATCH_RUN_ID = (
    "1f2d5675c7ed478ca55cbdb5eff4f790"
)

BATCH_MODEL_URI = (
    f"runs:/{BATCH_RUN_ID}/"
    "xgb_temporal_cv_3m_dev_pipeline"
)

BATCH_FEATURE_TABLE = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_features_v2"
)

BATCH_FEATURE_VERSION = 31

BATCH_AS_OF_DATE = "2025-10-31"

BATCH_INPUT_MODE = "FEATURE_TABLE"

BATCH_PROPOSED_STAGING_TABLE = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_churn_model_output_3m_staging"
)

BATCH_BUSINESS_OUTPUT_TABLE = (
    "mer_wealth_dev.mer_wealth_normalized."
    "mscs_mrt_fact_churnmodeloutput"
)

SILVER_DECRYPTION_ENABLED = False


print("=== DEV BATCH CONFIGURATION ===")

print("Environment:", BATCH_ENVIRONMENT)

print("Horizon:", BATCH_HORIZON_MONTHS)

print("Threshold:", BATCH_THRESHOLD)

print("Model URI:", BATCH_MODEL_URI)

print("Feature table:", BATCH_FEATURE_TABLE)

print("Feature version:", BATCH_FEATURE_VERSION)

print("As-of date:", BATCH_AS_OF_DATE)

print("Input mode:", BATCH_INPUT_MODE)

print(
    "Silver decryption enabled:",
    SILVER_DECRYPTION_ENABLED
)


# =================================================
# 2. VERIFY SAVED DEV MODEL
# =================================================

print("\n=== DEV MODEL VERIFICATION ===")

client = MlflowClient()

batch_model_run = client.get_run(
    BATCH_RUN_ID
)

assert batch_model_run.info.status == "FINISHED"

assert (

    batch_model_run.data.tags.get(
        "environment"
    )

    == "DEV"

)

assert (

    batch_model_run.data.tags.get(
        "artifact_verification"
    )

    == "PASSED"

)

assert (

    batch_model_run.data.tags.get(
        "label_free_inference"
    )

    == "PASSED"

)

assert float(

    batch_model_run.data.params[
        "selected_threshold"
    ]

) == BATCH_THRESHOLD

print("DEV model verification: PASSED")


# =================================================
# 3. LOAD SAVED FEATURE CONTRACT
# =================================================

print("\n=== LOADING FEATURE CONTRACT ===")

contract_path = mlflow.artifacts.download_artifacts(

    artifact_uri=(

        f"runs:/{BATCH_RUN_ID}/"

        "dev_feature_contract.json"

    )

)

with open(contract_path, "r") as file:

    batch_feature_contract = json.load(file)

BATCH_RAW_FEATURES = (
    batch_feature_contract["raw_features"]
)

BATCH_NUMERIC_FEATURES = (
    batch_feature_contract["numeric_features"]
)

BATCH_CATEGORICAL_FEATURES = (
    batch_feature_contract["categorical_features"]
)

BATCH_FEATURE_SCHEMA = (
    batch_feature_contract["feature_schema"]
)

assert len(BATCH_RAW_FEATURES) == 82

assert len(BATCH_NUMERIC_FEATURES) == 78

assert len(BATCH_CATEGORICAL_FEATURES) == 4

print("Raw features:", len(BATCH_RAW_FEATURES))

print(
    "Numeric features:",
    len(BATCH_NUMERIC_FEATURES)
)

print(
    "Categorical features:",
    len(BATCH_CATEGORICAL_FEATURES)
)

print("Feature contract loading: PASSED")


# =================================================
# 4. LOAD EXISTING VERSIONED FEATURE TABLE
# =================================================

print("\n=== FEATURE TABLE VERIFICATION ===")

batch_feature_source = (

    spark.read

    .option(
        "versionAsOf",
        BATCH_FEATURE_VERSION
    )

    .table(
        BATCH_FEATURE_TABLE
    )

)

print(

    "Available columns:",

    len(batch_feature_source.columns)

)

print("\n=== FEATURE TABLE SCHEMA ===")

batch_feature_source.printSchema()


# =================================================
# 5. VERIFY REQUIRED FEATURE COLUMNS
# =================================================

print("\n=== REQUIRED FEATURE VERIFICATION ===")

missing_columns = [

    column

    for column in BATCH_RAW_FEATURES

    if column not in batch_feature_source.columns

]

print("Missing features:", missing_columns)

assert not missing_columns, (

    f"Required features missing: {missing_columns}"

)

for key in [

    "account_id",

    "as_of_date"

]:

    assert key in batch_feature_source.columns, (

        f"Missing required key: {key}"

    )

print("Required feature verification: PASSED")


# =================================================
# 6. VERIFY FEATURE DATATYPES
# =================================================

print("\n=== FEATURE DATATYPE VERIFICATION ===")

expected_types = {

    item["name"]: item["data_type"]

    for item in BATCH_FEATURE_SCHEMA

}

actual_types = {

    field.name: field.dataType.simpleString()

    for field in batch_feature_source.schema.fields

}

datatype_mismatches = []

for feature in BATCH_RAW_FEATURES:

    expected = expected_types[feature]

    actual = actual_types[feature]

    if expected != actual:

        datatype_mismatches.append({

            "feature": feature,

            "expected_type": expected,

            "actual_type": actual

        })

if datatype_mismatches:

    for mismatch in datatype_mismatches:

        print(mismatch)

else:

    print("All 82 feature datatypes match")

assert not datatype_mismatches, (

    "Source datatypes do not match saved model. "

    "Review before scoring."

)

print("Feature datatype verification: PASSED")


# =================================================
# 7. VERIFY DEV SCORING SNAPSHOT
# =================================================

print("\n=== DEV SNAPSHOT VERIFICATION ===")

batch_snapshot = batch_feature_source.filter(

    F.col("as_of_date")

    ==

    F.to_date(
        F.lit(BATCH_AS_OF_DATE)
    )

)

batch_snapshot_check = batch_snapshot.agg(

    F.count("*").alias("rows"),

    F.countDistinct(

        "account_id",

        "as_of_date"

    ).alias("unique_keys"),

    F.sum(

        F.when(

            F.col("account_id").isNull()

            |

            F.col("as_of_date").isNull(),

            1

        ).otherwise(0)

    ).alias("invalid_keys")

).first().asDict()

print(batch_snapshot_check)

assert batch_snapshot_check["rows"] > 0

assert (

    batch_snapshot_check["rows"]

    ==

    batch_snapshot_check["unique_keys"]

), "Duplicate account snapshot records"

assert batch_snapshot_check["invalid_keys"] == 0

print("Snapshot verification: PASSED")

print(

    "Previously evaluated October TEST records:",

    842259

)

print(

    "Current feature snapshot records:",

    batch_snapshot_check["rows"]

)

if batch_snapshot_check["rows"] != 842259:

    print(

        "Note: Feature snapshot population differs "

        "from the previous labelled TEST population. "

        "Confirm scoring eligibility before batch execution."

    )


# =================================================
# 8. INSPECT POTENTIAL OUTPUT METADATA FIELDS
# =================================================

print("\n=== OUTPUT METADATA AVAILABILITY ===")

metadata_keywords = [

    "account_id",

    "accountid",

    "member",

    "customer",

    "balance",

    "fum",

    "fund_under_management",

    "benefit",

    "product",

    "database",

    "fund_name"

]

candidate_metadata_columns = [

    column

    for column in batch_feature_source.columns

    if any(

        keyword in column.lower()

        for keyword in metadata_keywords

    )

]

for column in candidate_metadata_columns:

    print(

        column,

        ":",

        actual_types[column]

    )

print(

    "Potential metadata columns:",

    len(candidate_metadata_columns)

)


# =================================================
# 9. INSPECT OUTPUT TABLE AVAILABILITY
# =================================================

print("\n=== OUTPUT TABLE AVAILABILITY ===")

for table_name in [

    BATCH_PROPOSED_STAGING_TABLE,

    BATCH_BUSINESS_OUTPUT_TABLE

]:

    print("\nTable:", table_name)

    try:

        exists = spark.catalog.tableExists(

            table_name

        )

        print("Exists:", exists)

        if exists:

            print("Existing schema:")

            spark.table(
                table_name
            ).printSchema()

        else:

            print(

                "Table not found or not visible. "

                "No table will be created in this cell."

            )

    except Exception as error:

        print(

            "Table inspection unavailable:",

            str(error)[:1000]

        )


# =================================================
# 10. PROPOSED BATCH SCORING CONTRACT
# =================================================

print("\n=== BATCH SCORING CONTRACT ===")

print("Input mode: FEATURE_TABLE")

print("Model input: 82 approved raw features")

print("Scoring grain: account_id + as_of_date")

print("Ground truth required for inference: No")

print("Class weights required for inference: No")

print("Model score calibrated: No")

print("Classification threshold:", BATCH_THRESHOLD)

print("Silver source decryption required now: No")

print(

    "Silver direct-source integration:",

    "PENDING_APPROVED_UTILITY"

)


# =================================================
# 11. FINAL STATUS
# =================================================

print("\n" + "=" * 70)

print("DEV BATCH CONTRACT PRECHECK COMPLETED")

print("Model artifact verified: Yes")

print("Feature contract verified: Yes")

print("Feature datatypes verified: Yes")

print("DEV snapshot verified: Yes")

print("Output schema approval: Pending")

print("Models trained: 0")

print("Models registered: 0")

print("Tables created: 0")

print("Tables modified: 0")

print("Batch scoring performed: No")

print("Reserved QA evaluated: No")

print(

    "Runtime (minutes):",

    round(

        (

            time.time() - start_time

        ) / 60,

        2

    )

)
