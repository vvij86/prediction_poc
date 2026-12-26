# CELL 71 - SAVED LOGISTIC REGRESSION TEST EVALUATION
# Existing TEST population - development diagnostic
# No retraining or threshold tuning

import time
import mlflow
import mlflow.spark

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)
from pyspark import StorageLevel

start_time = time.time()

LR_RUN_ID = "3f140ff8be7e438190182fa5cb7cc167"

LR_MODEL_URI = (
    f"runs:/{LR_RUN_ID}/pipeline_model"
)

LR_THRESHOLD = 0.25

EXPECTED_TEST_ROWS = 1689119
EXPECTED_TEST_POSITIVES = 23990

ACTUAL_LABEL = "_comparison_actual_churn"

lr_test_data = None
lr_scores = None

try:

    # ======================================
    # 1. VERIFY SAVED RUN
    # ======================================

    print("=== LOGISTIC REGRESSION RUN VERIFICATION ===")

    lr_run = mlflow.get_run(LR_RUN_ID)

    print("Run ID:", LR_RUN_ID)
    print("Run status:", lr_run.info.status)

    print("\nLogged parameters:")

    for key, value in sorted(
        lr_run.data.params.items()
    ):

        if any(
            term in key.lower()
            for term in [
                "threshold",
                "horizon",
                "feature",
                "version",
                "weight"
            ]
        ):

            print(key, ":", value)

    logged_threshold = lr_run.data.params.get(
        "selected_threshold"
    )

    if logged_threshold is not None:

        assert abs(
            float(logged_threshold) - LR_THRESHOLD
        ) < 1e-9, "Threshold mismatch - review required"

    else:

        print(
            "NOTE: Using the previously reported "
            "validation threshold of 0.25. "
            "Verify against the saved LR evaluation."
        )

    client = mlflow.tracking.MlflowClient()

    lr_artifacts = [
        item.path
        for item in client.list_artifacts(LR_RUN_ID)
    ]

    print("\nAvailable artifacts:", lr_artifacts)

    assert "pipeline_model" in lr_artifacts, \
        "Saved LR pipeline artifact requires review"

    # ======================================
    # 2. LOAD MODEL
    # ======================================

    print("\n=== LOADING LOGISTIC REGRESSION ===")

    lr_pipeline = mlflow.spark.load_model(
        LR_MODEL_URI
    )

    print("Pipeline loading: PASSED")
    print("Pipeline stages:", len(lr_pipeline.stages))

    # ======================================
    # 3. BUILD EXISTING TEST POPULATION
    # ======================================

    test_keys = (
        assignments
        .filter(
            F.col("split_type") == "TEST"
        )
        .select(*KEYS)
    )

    test_features = features.withColumn(
        "_lr_feature_matched",
        F.lit(1)
    )

    test_truth = ground_truth.select(

        *KEYS,

        F.col("target_churn_3m")
         .cast("double")
         .alias(ACTUAL_LABEL)
    )

    lr_test_data = (
        test_keys
        .join(test_features, KEYS, "left")
        .join(test_truth, KEYS, "left")
        .persist(StorageLevel.DISK_ONLY)
    )

    # ======================================
    # 4. VERIFY TEST DATASET
    # ======================================

    verification = lr_test_data.agg(

        F.count("*").alias("rows"),

        F.countDistinct(
            F.struct(*KEYS)
        ).alias("unique_keys"),

        F.sum(ACTUAL_LABEL).alias("positives"),

        F.sum(
            F.when(
                F.col("_lr_feature_matched").isNull(),
                1
            ).otherwise(0)
        ).alias("unmatched"),

        F.sum(
            F.when(
                F.col(ACTUAL_LABEL).isNull() |
                (~F.col(ACTUAL_LABEL).isin(0.0, 1.0)),
                1
            ).otherwise(0)
        ).alias("invalid_labels")

    ).first().asDict()

    print("\n=== TEST POPULATION VERIFICATION ===")

    print(verification)

    assert verification["rows"] == EXPECTED_TEST_ROWS

    assert verification["unique_keys"] == \
        EXPECTED_TEST_ROWS

    assert verification["positives"] == \
        EXPECTED_TEST_POSITIVES

    assert verification["unmatched"] == 0

    assert verification["invalid_labels"] == 0

    print("TEST population verification: PASSED")

    # ======================================
    # 5. LOGISTIC REGRESSION SCORING
    # ======================================

    print("\n=== TEST SCORING STARTED ===")

    lr_scores = (
        lr_pipeline
        .transform(lr_test_data)
        .withColumn(
            "positive_score",
            vector_to_array("probability")[1]
        )
        .withColumn(
            "predicted_churn",

            F.when(
                F.col("positive_score") >=
                LR_THRESHOLD,
                1
            ).otherwise(0)
        )
        .select(
            "as_of_date",
            "database_code",
            "member_source",
            "benefit_class",
            ACTUAL_LABEL,
            "positive_score",
            "predicted_churn"
        )
        .withColumn(
            "tp",
            F.when(
                (F.col(ACTUAL_LABEL) == 1) &
                (F.col("predicted_churn") == 1),
                1
            ).otherwise(0)
        )
        .withColumn(
            "fp",
            F.when(
                (F.col(ACTUAL_LABEL) == 0) &
                (F.col("predicted_churn") == 1),
                1
            ).otherwise(0)
        )
        .withColumn(
            "fn",
            F.when(
                (F.col(ACTUAL_LABEL) == 1) &
                (F.col("predicted_churn") == 0),
                1
            ).otherwise(0)
        )
        .withColumn(
            "tn",
            F.when(
                (F.col(ACTUAL_LABEL) == 0) &
                (F.col("predicted_churn") == 0),
                1
            ).otherwise(0)
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    # ======================================
    # 6. CONFUSION MATRIX
    # ======================================

    lr_summary = lr_scores.agg(

        F.count("*").alias("population"),

        F.sum(ACTUAL_LABEL).alias("actual_churn"),

        F.sum("predicted_churn")
         .alias("predicted_churn"),

        F.sum("tp").alias("tp"),

        F.sum("fp").alias("fp"),

        F.sum("fn").alias("fn"),

        F.sum("tn").alias("tn"),

        F.sum(
            F.when(
                F.col("positive_score").isNull() |
                F.isnan("positive_score") |
                (F.col("positive_score") < 0) |
                (F.col("positive_score") > 1),
                1
            ).otherwise(0)
        ).alias("invalid_scores")

    ).first().asDict()

    assert lr_summary["population"] == \
        EXPECTED_TEST_ROWS

    assert lr_summary["actual_churn"] == \
        EXPECTED_TEST_POSITIVES

    assert lr_summary["invalid_scores"] == 0

    lr_test_data.unpersist()

    tp = lr_summary["tp"]
    fp = lr_summary["fp"]
    fn = lr_summary["fn"]

    lr_precision = (
        tp / (tp + fp)
        if tp + fp > 0 else 0.0
    )

    lr_recall = tp / (tp + fn)

    lr_f2 = (
        5 * tp
        / (5 * tp + 4 * fn + fp)
    )

    lr_roc_auc = BinaryClassificationEvaluator(
        labelCol=ACTUAL_LABEL,

        rawPredictionCol="positive_score",

        metricName="areaUnderROC"

    ).evaluate(lr_scores)

    lr_pr_auc = BinaryClassificationEvaluator(
        labelCol=ACTUAL_LABEL,

        rawPredictionCol="positive_score",

        metricName="areaUnderPR"

    ).evaluate(lr_scores)

    lr_result = {
        "model": "TUNED_LOGISTIC_REGRESSION",

        "threshold": LR_THRESHOLD,

        **lr_summary,

        "precision": lr_precision,

        "recall": lr_recall,

        "f2": lr_f2,

        "roc_auc": lr_roc_auc,

        "pr_auc": lr_pr_auc
    }

    print("\n=== LOGISTIC REGRESSION TEST PERFORMANCE ===")

    for key, value in lr_result.items():

        print(f"{key}: {value}")

    # ======================================
    # 7. MONTH-WISE PERFORMANCE
    # ======================================

    print("\n=== MONTH-WISE LR TEST PERFORMANCE ===")

    monthly_lr = (
        lr_scores.groupBy("as_of_date")
        .agg(
            F.count("*").alias("population"),

            F.sum(ACTUAL_LABEL).alias("actual_churn"),

            F.sum("tp").alias("tp"),

            F.sum("fp").alias("fp"),

            F.sum("fn").alias("fn"),

            F.sum("tn").alias("tn")
        )
        .withColumn(
            "recall_pct",

            F.round(
                100.0 * F.col("tp")
                / F.col("actual_churn"),
                4
            )
        )
        .withColumn(
            "precision_pct",

            F.when(
                (F.col("tp") + F.col("fp")) > 0,

                F.round(
                    100.0 * F.col("tp")
                    / (F.col("tp") + F.col("fp")),
                    4
                )
            )
        )
    )

    display(
        monthly_lr.orderBy("as_of_date")
    )

    # ======================================
    # 8. COMPARE SAVED RF VS LR
    # ======================================

    import pandas as pd

    rf_result = {
        "model": "OPTUNA_RANDOM_FOREST",

        "threshold": 0.036,

        "population": 1689119,

        "actual_churn": 23990,

        "predicted_churn": 3296,

        "tp": 618,

        "fp": 2678,

        "fn": 23372,

        "tn": 1662451,

        "invalid_scores": 0,

        "precision": 0.1875,

        "recall": 0.025760733639016258,

        "f2": 0.031131619247199163,

        "roc_auc": 0.6183286226049728,

        "pr_auc": 0.03601580324032222
    }

    lr_rf_comparison = pd.DataFrame(
        [rf_result, lr_result]
    )

    print("\n=== RF VS LOGISTIC REGRESSION TEST COMPARISON ===")

    display(lr_rf_comparison)

    print(
        lr_rf_comparison.to_string(index=False)
    )

    print(
        "\nAdditional churners detected by LR:",
        lr_result["tp"] - rf_result["tp"]
    )

    print(
        "False negatives reduced by:",
        rf_result["fn"] - lr_result["fn"]
    )

finally:

    if lr_test_data is not None:
        lr_test_data.unpersist()

    if lr_scores is not None:
        lr_scores.unpersist()

print("\n" + "=" * 70)
print("LOGISTIC REGRESSION TEST EVALUATION COMPLETED")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("Threshold retuning performed: No")
print("Reserved QA dataset accessed: No")

print(
    "Runtime (minutes):",
    round(
        (time.time() - start_time) / 60,
        2
    )
)
