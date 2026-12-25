# CELL 52
# Validation vs TEST feature drift diagnosis
# Read-only / no retraining / no scoring
# No threshold tuning
# No model registration
# Reserved QA data excluded

import time
import math
import pandas as pd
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

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

EXPECTED_VERSIONS = {

    FEATURE_TABLE: 31,

    GROUND_TRUTH_TABLE: 3,

    SPLIT_TABLE: 0
}

# --------------------------------------------------
# 1. Verify dataset versions
# --------------------------------------------------

def verify_versions():

    for table_name, expected in (
        EXPECTED_VERSIONS.items()
    ):

        current = int(

            spark.sql(

                f"DESCRIBE HISTORY "
                f"{table_name} LIMIT 1"

            ).first()["version"]
        )

        assert current == expected, (
            f"Version changed: {table_name}"
        )

        print(table_name, current, "PASSED")


verify_versions()

# --------------------------------------------------
# 2. Load source data
# --------------------------------------------------

features = spark.read.table(FEATURE_TABLE)

temporal_split = spark.read.table(SPLIT_TABLE)

assignments = (

    temporal_split

    .withColumn(

        "_split",

        F.upper(F.trim(F.col("split_type")))
    )

    .filter(

        F.col("_split").isin(

            "TRAIN",

            "VALIDATION",

            "TEST"
        )
    )

    .select(

        *KEY_COLUMNS,

        "_split",

        F.col(TARGET_COLUMN)

        .cast("double")

        .alias("_actual_churn")
    )
)

# --------------------------------------------------
# 3. Churn prevalence by historical snapshot
# --------------------------------------------------

print("\n=== MONTHLY CHURN PREVALENCE ===")

monthly_population = (

    assignments

    .groupBy(

        "_split",

        "as_of_date"
    )

    .agg(

        F.count("*").alias("population"),

        F.sum("_actual_churn").alias(
            "actual_churn"
        ),

        F.avg("_actual_churn").alias(
            "actual_churn_rate"
        )
    )

    .orderBy("as_of_date")
)

display(monthly_population)

# --------------------------------------------------
# 4. Retrieve actual model input columns
# --------------------------------------------------

pipeline = mlflow.spark.load_model(MODEL_URI)

numeric_features = []

categorical_features = []

for stage in pipeline.stages:

    stage_name = stage.__class__.__name__

    if stage_name == "ImputerModel":

        numeric_features.extend(

            stage.getInputCols()
        )

    elif stage_name == "StringIndexerModel":

        if stage.isSet(stage.inputCols):

            categorical_features.extend(

                stage.getInputCols()
            )

        elif stage.isSet(stage.inputCol):

            categorical_features.append(

                stage.getInputCol()
            )

numeric_features = sorted(

    set(numeric_features)
)

categorical_features = sorted(

    set(categorical_features)
)

all_features = sorted(

    set(numeric_features)

    | set(categorical_features)
)

missing_features = sorted(

    set(all_features) - set(features.columns)
)

assert not missing_features, (

    f"Missing model inputs: {missing_features}"
)

print("\nNumerical model inputs:", len(numeric_features))

print("Categorical model inputs:", len(categorical_features))

# --------------------------------------------------
# 5. Select validation and TEST features only
# --------------------------------------------------

comparison_keys = (

    assignments

    .filter(

        F.col("_split").isin(

            "VALIDATION",

            "TEST"
        )
    )

    .select(

        *KEY_COLUMNS,

        "_split"
    )
)

comparison_data = (

    features

    .select(

        *KEY_COLUMNS,

        *all_features
    )

    .join(

        comparison_keys,

        KEY_COLUMNS,

        "inner"
    )
)

# --------------------------------------------------
# 6. Numeric feature statistics
# --------------------------------------------------

aggregations = [

    F.count("*").alias("_rows")
]

for name in numeric_features:

    value = F.col(name).cast("double")

    missing = (

        value.isNull()

        | F.isnan(value)

        | (F.abs(value) == float("inf"))
    )

    clean_value = F.when(

        ~missing,

        value
    )

    aggregations.extend([

        F.avg(

            F.when(missing, 1.0)

            .otherwise(0.0)

        ).alias(f"{name}__null_rate"),

        F.avg(

            F.when(clean_value == 0.0, 1.0)

            .when(clean_value.isNotNull(), 0.0)

        ).alias(f"{name}__zero_rate"),

        F.avg(clean_value).alias(

            f"{name}__mean"
        ),

        F.stddev_pop(clean_value).alias(

            f"{name}__stddev"
        )
    ])

# --------------------------------------------------
# 7. Categorical feature statistics
# --------------------------------------------------

for name in categorical_features:

    value = F.trim(

        F.col(name).cast("string")
    )

    aggregations.extend([

        F.avg(

            F.when(

                value.isNull() | (value == ""),

                1.0

            ).otherwise(0.0)

        ).alias(f"{name}__null_rate"),

        F.approx_count_distinct(value).alias(

            f"{name}__distinct_count"
        )
    ])

print("\n=== CALCULATING FEATURE DRIFT ===")

statistics = (

    comparison_data

    .groupBy("_split")

    .agg(*aggregations)

    .collect()
)

stats_by_split = {

    row["_split"]: row.asDict()

    for row in statistics
}

validation = stats_by_split["VALIDATION"]

test = stats_by_split["TEST"]

assert validation["_rows"] == 1750292

assert test["_rows"] == 1689119

# --------------------------------------------------
# 8. Calculate feature drift indicators
# --------------------------------------------------

def difference(a, b):

    if a is None or b is None:

        return None

    return b - a


numeric_results = []

for name in numeric_features:

    val_null = validation[f"{name}__null_rate"]

    test_null = test[f"{name}__null_rate"]

    val_zero = validation[f"{name}__zero_rate"]

    test_zero = test[f"{name}__zero_rate"]

    val_mean = validation[f"{name}__mean"]

    test_mean = test[f"{name}__mean"]

    val_std = validation[f"{name}__stddev"]

    null_shift = difference(val_null, test_null)

    zero_shift = difference(val_zero, test_zero)

    mean_shift = difference(val_mean, test_mean)

    standardized_mean_shift = (

        abs(mean_shift) / val_std

        if (

            mean_shift is not None

            and val_std is not None

            and val_std > 1e-12
        )

        else None
    )

    alerts = []

    if (

        null_shift is not None

        and abs(null_shift) >= 0.10
    ):

        alerts.append("NULL_RATE_SHIFT")

    if (

        zero_shift is not None

        and abs(zero_shift) >= 0.10
    ):

        alerts.append("ZERO_RATE_SHIFT")

    if (

        standardized_mean_shift is not None

        and standardized_mean_shift >= 0.50
    ):

        alerts.append("MEAN_SHIFT")

    if (

        val_mean is None

    ) != (

        test_mean is None
    ):

        alerts.append("FEATURE_AVAILABILITY_CHANGED")

    if (

        val_std is not None

        and val_std <= 1e-12

        and mean_shift is not None

        and abs(mean_shift) > 1e-12
    ):

        alerts.append("CONSTANT_FEATURE_CHANGED")

    numeric_results.append({

        "feature": name,

        "validation_null_pct": val_null * 100,

        "test_null_pct": test_null * 100,

        "null_shift_pp": (

            null_shift * 100

            if null_shift is not None

            else None
        ),

        "validation_zero_pct": (

            val_zero * 100

            if val_zero is not None

            else None
        ),

        "test_zero_pct": (

            test_zero * 100

            if test_zero is not None

            else None
        ),

        "validation_mean": val_mean,

        "test_mean": test_mean,

        "standardized_mean_shift": (

            standardized_mean_shift
        ),

        "alert_count": len(alerts),

        "drift_alerts": ", ".join(alerts)
    })

numeric_drift_df = pd.DataFrame(

    numeric_results
)

numeric_drift_df = numeric_drift_df.sort_values(

    [

        "alert_count",

        "standardized_mean_shift"
    ],

    ascending=False
)

print("\n=== NUMERICAL FEATURE DRIFT ===")

display(numeric_drift_df)

# --------------------------------------------------
# 9. Categorical feature drift
# --------------------------------------------------

categorical_results = []

for name in categorical_features:

    categorical_results.append({

        "feature": name,

        "validation_null_pct": (

            validation[f"{name}__null_rate"] * 100
        ),

        "test_null_pct": (

            test[f"{name}__null_rate"] * 100
        ),

        "validation_distinct_count": (

            validation[f"{name}__distinct_count"]
        ),

        "test_distinct_count": (

            test[f"{name}__distinct_count"]
        )
    })

print("\n=== CATEGORICAL FEATURE DRIFT ===")

display(

    pd.DataFrame(categorical_results)
)

# --------------------------------------------------
# 10. Important business feature diagnostics
# --------------------------------------------------

priority_patterns = (

    r"investment_value|balance|fum|"

    r"contribution|partial_rollover|"

    r"withdrawal|tenure|transfer_intent|"

    r"days_since|death_cover"
)

priority_features = numeric_drift_df[

    numeric_drift_df["feature"].str.contains(

        priority_patterns,

        case=False,

        regex=True
    )
]

print("\n=== PRIORITY BUSINESS FEATURES ===")

display(priority_features)

# --------------------------------------------------
# 11. Final summary
# --------------------------------------------------

verify_versions()

flagged_features = numeric_drift_df[

    numeric_drift_df["alert_count"] > 0
]

print("\n" + "=" * 80)

print("FEATURE DRIFT DIAGNOSIS COMPLETED")

print("=" * 80)

print("Validation records:", validation["_rows"])

print("TEST records:", test["_rows"])

print("Numerical features:", len(numeric_features))

print("Categorical features:", len(categorical_features))

print("Features with drift alerts:", len(flagged_features))

print("Source-level leakage audit: PENDING")

print("Models trained: 0")

print("Models scored: 0")

print("Models registered: 0")

print("Tables modified: 0")

print(

    "Total runtime (minutes):",

    round((time.time() - start_time) / 60, 2)
)

print("=" * 80)
