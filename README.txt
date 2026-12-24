# Cell 13 - Threshold Optimisation and Lift Analysis

import pandas as pd
from pyspark import StorageLevel
from pyspark.ml.evaluation import BinaryClassificationEvaluator

def evaluate_pipeline(model, run_id):

    logged_metrics = client.get_run(run_id).data.metrics

    # Score raw validation features without target labels
    scored = (
        model.transform(
            validation_df.drop(target, "_split_label")
        )
        .select(
            *keys,
            vector_to_array(F.col("probability"))[1]
                .alias("churn_score"),
            F.col("prediction").alias("original_prediction")
        )
        .join(validation_keys, keys, "inner")
        .withColumnRenamed("_split_label", "label")
        .select("churn_score", "original_prediction", "label")
        .persist(StorageLevel.DISK_ONLY)
    )

    try:

        # 1. Score distribution and baseline verification

        summary = scored.agg(
            F.count("*").alias("total"),
            F.sum("label").alias("actual_churn"),
            F.min("churn_score").alias("min_score"),
            F.max("churn_score").alias("max_score"),
            F.avg("churn_score").alias("avg_score"),

            F.sum(F.when(
                F.col("churn_score").isNull()
                | F.isnan("churn_score")
                | (~F.col("churn_score").between(0, 1)),
                1
            ).otherwise(0)).alias("invalid_scores"),

            F.sum(F.when(
                (F.col("label") == 1)
                & (F.col("original_prediction") == 1), 1
            ).otherwise(0)).alias("tp"),

            F.sum(F.when(
                (F.col("label") == 0)
                & (F.col("original_prediction") == 1), 1
            ).otherwise(0)).alias("fp"),

            F.sum(F.when(
                (F.col("label") == 1)
                & (F.col("original_prediction") == 0), 1
            ).otherwise(0)).alias("fn"),

            F.sum(F.when(
                (F.col("label") == 0)
                & (F.col("original_prediction") == 0), 1
            ).otherwise(0)).alias("tn")

        ).first().asDict()

        print("=== SCORE DISTRIBUTION ===")
        print(summary)

        assert summary["total"] == int(
            logged_metrics["validation_row_count"]
        )

        assert summary["invalid_scores"] == 0

        for metric in ["tp", "fp", "fn", "tn"]:
            assert summary[metric] == int(
                logged_metrics[f"confusion_{metric}"]
            ), f"Original prediction mismatch: {metric}"

        print("Original prediction counts reproduced")

        # 2. Recalculate ranking metrics

        for metric_name, logged_name in [
            ("areaUnderROC", "roc_auc"),
            ("areaUnderPR", "pr_auc")
        ]:
            evaluator = BinaryClassificationEvaluator(
                labelCol="label",
                rawPredictionCol="churn_score",
                metricName=metric_name
            )

            value = evaluator.evaluate(scored)

            print(
                logged_name,
                "Recalculated:", round(value, 6),
                "Logged:", round(logged_metrics[logged_name], 6)
            )

            assert abs(
                value - logged_metrics[logged_name]
            ) <= 0.005, f"Review {logged_name} mismatch"

        # 3. Fixed thresholds

        thresholds = [
            0.50, 0.30, 0.20, 0.10, 0.075,
            0.05, 0.04, 0.035, 0.03,
            0.025, 0.02, 0.015, 0.01
        ]

        checks = [
            (f"Threshold {t}", t)
            for t in thresholds
        ]

        # 4. Top-risk percentile boundaries

        quantiles = scored.approxQuantile(
            "churn_score",
            [0.80, 0.90, 0.95, 0.99],
            0.0005
        )

        checks += [
            (f"Top {pct}%", cutoff)
            for pct, cutoff in zip(
                [20, 10, 5, 1], quantiles
            )
        ]

        # 5. Calculate all threshold metrics

        expressions = []

        for i, (_, threshold) in enumerate(checks):

            predicted = F.col("churn_score") >= threshold

            expressions.extend([
                F.sum(F.when(
                    predicted & (F.col("label") == 1), 1
                ).otherwise(0)).alias(f"tp_{i}"),

                F.sum(F.when(
                    predicted & (F.col("label") == 0), 1
                ).otherwise(0)).alias(f"fp_{i}")
            ])

        counts = scored.agg(*expressions).first().asDict()

        total = summary["total"]
        actual = summary["actual_churn"]
        prevalence = actual / total

        results = []

        for i, (scenario, threshold) in enumerate(checks):

            tp = counts[f"tp_{i}"]
            fp = counts[f"fp_{i}"]
            fn = actual - tp
            predicted = tp + fp

            precision = tp / predicted if predicted else 0
            recall = tp / actual

            results.append({
                "scenario": scenario,
                "threshold": round(threshold, 6),
                "predicted_churn": predicted,
                "actual_churn_detected": tp,
                "false_positives": fp,
                "false_negatives": fn,
                "precision_pct": round(precision * 100, 2),
                "recall_pct": round(recall * 100, 2),
                "alert_pct": round(predicted / total * 100, 2),
                "lift": round(precision / prevalence, 2)
            })

        return pd.DataFrame(results)

    finally:
        scored.unpersist()


# Execute Random Forest evaluation

rf_threshold_results = evaluate_pipeline(
    loaded_model,
    candidate_run_id
)

display(rf_threshold_results)
