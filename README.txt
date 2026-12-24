# Cell 18 - Random Forest consistency verification

from pyspark.sql import functions as F

candidate_run = client.get_run(candidate_run_id)

print("Run ID:", candidate_run_id)
print("Run name:",
      candidate_run.data.tags.get("mlflow.runName"))
print("Target column:", target)
print("Join keys:", keys)

print("\nLoaded model stages:")

for stage in getattr(loaded_model, "stages", []):
    print(type(stage).__name__)

thresholds = [0.5, 0.035]

expressions = [
    F.count("*").alias("total_rows"),
    F.countDistinct(*keys).alias("distinct_keys"),
    F.sum("_split_label").alias("actual_churn"),
    F.sum(
        F.when(
            F.col("churn_score").isNull()
            | F.isnan("churn_score")
            | (F.col("churn_score") < 0)
            | (F.col("churn_score") > 1),
            1
        ).otherwise(0)
    ).alias("invalid_scores")
]

for i, threshold in enumerate(thresholds):

    predicted = F.col("churn_score") >= threshold

    expressions.extend([
        F.sum(
            F.when(
                predicted & (F.col("_split_label") == 1),
                1
            ).otherwise(0)
        ).alias(f"tp_{i}"),

        F.sum(
            F.when(
                predicted & (F.col("_split_label") == 0),
                1
            ).otherwise(0)
        ).alias(f"fp_{i}")
    ])

result = rf_diagnostic.agg(*expressions).first()

print("\nTotal rows:", result["total_rows"])
print("Distinct keys:", result["distinct_keys"])
print("Actual churn:", result["actual_churn"])
print("Invalid scores:", result["invalid_scores"])

for i, threshold in enumerate(thresholds):

    tp = result[f"tp_{i}"]
    fp = result[f"fp_{i}"]
    fn = result["actual_churn"] - tp

    print(
        f"Threshold={threshold}: "
        f"TP={tp}, FP={fp}, FN={fn}"
    )
