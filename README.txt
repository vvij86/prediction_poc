# Cell 12 - Validation Dataset and Smoke Test

import mlflow
import mlflow.spark
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

keys = ["account_id", "as_of_date"]
target = "target_churn_3m"

# 1. Read original table versions

features = (
    spark.read
    .option("versionAsOf", params["feature_source_version"])
    .table(params["feature_source_table"])
)

ground_truth = (
    spark.read
    .option("versionAsOf", params["ground_truth_table_version"])
    .table(params["ground_truth_table"])
)

splits = (
    spark.read
    .option("versionAsOf", params["temporal_split_table_version"])
    .table(params["temporal_split_table"])
)

# 2. Select VALIDATION records only

validation_keys = (
    splits
    .filter(
        (F.col("split_type") == "VALIDATION")
        & (F.col("is_supervised_split") == True)
        & (F.col("is_outcome_observable") == True)
    )
    .select(
        *keys,
        F.col(target).alias("_split_label")
    )
)

# 3. Reconstruct validation dataset

validation_df = (
    validation_keys
    .join(
        ground_truth.select(*keys, target),
        keys,
        "inner"
    )
    .join(features, keys, "inner")
)

# 4. Validate reconstructed dataset

stats = validation_df.agg(
    F.count("*").alias("total_rows"),
    F.countDistinct(*keys).alias("distinct_keys"),
    F.countDistinct("account_id").alias("distinct_accounts"),
    F.countDistinct("as_of_date").alias("snapshots"),
    F.sum(F.when(F.col(target) == 1, 1).otherwise(0))
        .alias("churn"),
    F.sum(F.when(F.col(target) == 0, 1).otherwise(0))
        .alias("non_churn"),
    F.sum(
        F.when(
            ~F.col(target).eqNullSafe(F.col("_split_label")),
            1
        ).otherwise(0)
    ).alias("label_mismatches")
).first()

print("=== VALIDATION DATASET SUMMARY ===")
print(stats.asDict())

# 5. Match original MLflow training metadata

metrics = candidate_run.data.metrics

assert stats.total_rows == int(metrics["validation_row_count"])
assert stats.distinct_keys == stats.total_rows
assert stats.distinct_accounts == int(
    metrics["validation_distinct_account_count"]
)
assert stats.snapshots == int(metrics["validation_snapshot_count"])
assert stats.churn == int(metrics["validation_positive_count"])
assert stats.non_churn == int(metrics["validation_negative_count"])
assert stats.label_mismatches == 0

print("Validation dataset checks PASSED")

# 6. Load saved Random Forest pipeline

print("Spark version:", spark.version)
print("MLflow version:", mlflow.__version__)

model_uri = f"runs:/{candidate_run_id}/pipeline_model"

loaded_model = mlflow.spark.load_model(model_uri)

print("Model loaded successfully")

# 7. Smoke test - 16 churn and 16 non-churn rows

smoke_df = (
    validation_df.filter(F.col(target) == 1).limit(16)
    .unionByName(
        validation_df.filter(F.col(target) == 0).limit(16)
    )
    .drop(target, "_split_label")
)

smoke_predictions = loaded_model.transform(smoke_df)

smoke_result = smoke_predictions.select(
    vector_to_array(F.col("probability"))[1]
        .alias("churn_score"),
    "prediction"
).toPandas()

assert len(smoke_result) == 32
assert smoke_result["churn_score"].between(0, 1).all()

display(smoke_result)

print("=== INFERENCE SMOKE TEST PASSED ===")
