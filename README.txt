# Cell 17 - Random Forest Diagnostic Audit

import json

# 1. Inspect model feature artifacts

for artifact_name in [
    "feature_selection_summary.json",
    "feature_importance_summary.json"
]:

    path = client.download_artifacts(
        candidate_run_id,
        artifact_name
    )

    with open(path, "r") as f:
        artifact_data = json.load(f)

    print("\n===", artifact_name, "===")

    if isinstance(artifact_data, dict):
        for key, value in artifact_data.items():

            if isinstance(value, list):
                print(f"\n{key} - {len(value)} items")

                if "select" in key.lower():
                    print(value)
                else:
                    print(value[:15])

            else:
                print(key, ":", value)

    else:
        print(str(artifact_data)[:5000])


# 2. Score validation records

rf_diagnostic = (
    loaded_model.transform(
        validation_df.drop(target, "_split_label")
    )
    .select(
        *keys,
        vector_to_array(F.col("probability"))[1]
            .alias("churn_score")
    )
    .join(validation_keys, keys, "inner")
)

# 3. Apply selected diagnostic threshold

rf_diagnostic = rf_diagnostic.withColumn(
    "predicted_churn",
    F.when(F.col("churn_score") >= 0.035, 1)
     .otherwise(0)
)

# 4. Calculate metrics per snapshot

snapshot_results = (
    rf_diagnostic
    .groupBy("as_of_date")
    .agg(
        F.count("*").alias("total_rows"),

        F.sum("_split_label").alias("actual_churn"),

        F.sum("predicted_churn").alias("predicted_churn"),

        F.sum(F.when(
            (F.col("_split_label") == 1)
            & (F.col("predicted_churn") == 1), 1
        ).otherwise(0)).alias("true_positives"),

        F.sum(F.when(
            (F.col("_split_label") == 0)
            & (F.col("predicted_churn") == 1), 1
        ).otherwise(0)).alias("false_positives"),

        F.sum(F.when(
            (F.col("_split_label") == 1)
            & (F.col("predicted_churn") == 0), 1
        ).otherwise(0)).alias("false_negatives")
    )
    .withColumn(
        "recall_pct",
        F.when(
            F.col("actual_churn") > 0,
            F.round(
                F.col("true_positives")
                / F.col("actual_churn") * 100, 2
            )
        )
    )
    .withColumn(
        "precision_pct",
        F.when(
            F.col("predicted_churn") > 0,
            F.round(
                F.col("true_positives")
                / F.col("predicted_churn") * 100, 2
            )
        )
    )
    .orderBy("as_of_date")
)

print("\n=== SNAPSHOT-LEVEL PERFORMANCE ===")

display(snapshot_results)
