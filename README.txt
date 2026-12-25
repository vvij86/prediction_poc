# CELL 51
# Independent temporal TEST evaluation
# Random Forest Optuna - 3 month horizon
#
# Frozen threshold: 0.036
# No model retraining
# No hyperparameter tuning
# No threshold optimization
# No model registration
# No output table writes
# Reserved QA data excluded

import time
import json
import math

import mlflow
import mlflow.spark

from mlflow.tracking import MlflowClient

from pyspark.sql import functions as F
from pyspark import StorageLevel

from pyspark.ml.functions import vector_to_array

from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)

start_time = time.time()

client = MlflowClient()

# --------------------------------------------------
# 1. Frozen model configuration
# --------------------------------------------------

RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

MODEL_URI = (
    f"runs:/{RUN_ID}/rf_optuna_full_pipeline"
)

SELECTED_THRESHOLD = 0.036

PREDICTION_HORIZON = 3

EXPECTED_TEST_ROWS = 1689119

EXPECTED_SNAPSHOT_COUNTS = {

    "2025-10-31": 842259,

    "2025-11-30": 846860
}

KEY_COLUMNS = [

    "account_id",

    "as_of_date"
]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_test_label"

SCORE_COLUMN = "_churn_score"

run = client.get_run(RUN_ID)

params = run.data.params

assert run.info.status == "FINISHED"

assert run.data.tags.get(
    "candidate_complete"
) == "true"

assert math.isclose(

    float(params["selected_threshold"]),

    SELECTED_THRESHOLD,

    abs_tol=1e-10
)

FEATURE_TABLE = params["feature_source_table"]

GROUND_TRUTH_TABLE = params["ground_truth_table"]

SPLIT_TABLE = params["temporal_split_table"]

EXPECTED_VERSIONS = {

    FEATURE_TABLE: 31,

    GROUND_TRUTH_TABLE: 3,

    SPLIT_TABLE: 0
}

# --------------------------------------------------
# 2. Verify current table versions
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

            f"Dataset version mismatch: "

            f"{table_name}"
        )

        print(

            table_name,

            "| Version:",

            current,

            "| PASSED"
        )


print("=== DATASET VERSION VERIFICATION ===")

verify_versions()

# --------------------------------------------------
# 3. Load selected model
# --------------------------------------------------

selected_pipeline = mlflow.spark.load_model(

    MODEL_URI
)

estimator = selected_pipeline.stages[-1]

assert estimator.numFeatures == 546

PROBABILITY_COLUMN = (
    estimator.getProbabilityCol()
)

print("\n=== SELECTED MODEL ===")

print("Algorithm: Random Forest")

print("Model URI:", MODEL_URI)

print("Threshold:", SELECTED_THRESHOLD)

print("Feature vector dimension:", 546)

print("Saved pipeline loading: PASSED")

# --------------------------------------------------
# 4. Isolate internal TEST assignments
# --------------------------------------------------

features = spark.read.table(

    FEATURE_TABLE
)

ground_truth = spark.read.table(

    GROUND_TRUTH_TABLE
)

temporal_split = spark.read.table(

    SPLIT_TABLE
)

test_assignments = (

    temporal_split

    .filter(

        F.upper(

            F.trim(F.col("split_type"))

        ) == "TEST"
    )

    .select(

        *KEY_COLUMNS,

        F.col(TARGET_COLUMN)

        .cast("double")

        .alias("_split_test_label")
    )
)

# Only internal TEST is selected.
# TRAIN, VALIDATION, EXCLUDED and QA are not scored.

test_keys = test_assignments.select(

    *KEY_COLUMNS
)

# --------------------------------------------------
# 5. Reconcile TEST ground truth
# --------------------------------------------------

ground_truth_labels = ground_truth.select(

    *KEY_COLUMNS,

    F.col(TARGET_COLUMN)

    .cast("double")

    .alias(LABEL_COLUMN)
)

test_labels = (

    test_assignments

    .join(

        ground_truth_labels,

        KEY_COLUMNS,

        "left"
    )

    .persist(StorageLevel.DISK_ONLY)
)

scored_test = None

try:

    print("\n=== TEST LABEL VERIFICATION ===")

    label_stats = test_labels.agg(

        F.count("*").alias("row_count"),

        F.countDistinct(

            F.struct(

                *[

                    F.col(key)

                    for key in KEY_COLUMNS
                ]
            )

        ).alias("unique_keys"),

        F.sum(

            F.when(

                F.col("account_id").isNull()

                | F.col("as_of_date").isNull(),

                1

            ).otherwise(0)

        ).alias("null_keys"),

        F.sum(

            F.when(

                F.col(LABEL_COLUMN).isNull()

                | F.isnan(F.col(LABEL_COLUMN))

                | ~F.col(LABEL_COLUMN).isin(0.0, 1.0),

                1

            ).otherwise(0)

        ).alias("invalid_labels"),

        F.sum(

            F.when(

                ~F.col(LABEL_COLUMN).eqNullSafe(

                    F.col("_split_test_label")
                ),

                1

            ).otherwise(0)

        ).alias("label_mismatches"),

        F.sum(

            F.when(

                F.col(LABEL_COLUMN) == 1.0,

                1

            ).otherwise(0)

        ).alias("actual_churn")

    ).first().asDict()

    print(label_stats)

    assert label_stats["row_count"] == (
        EXPECTED_TEST_ROWS
    )

    assert label_stats["unique_keys"] == (
        EXPECTED_TEST_ROWS
    )

    assert label_stats["null_keys"] == 0

    assert label_stats["invalid_labels"] == 0

    assert label_stats["label_mismatches"] == 0

    assert 0 < label_stats["actual_churn"] < (
        EXPECTED_TEST_ROWS
    )

    print("TEST label verification: PASSED")

    # --------------------------------------------------
    # 6. Build feature-only TEST input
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

    raw_test = (

        features

        .drop(*excluded_columns)

        .join(

            test_keys,

            KEY_COLUMNS,

            "left_semi"
        )
    )

    print("\n=== TEST SCORING STARTED ===")

    print("Prediction horizon:", PREDICTION_HORIZON)

    print("Decision threshold:", SELECTED_THRESHOLD)

    print("Expected records:", EXPECTED_TEST_ROWS)

    print("Reserved QA data: EXCLUDED")

    # --------------------------------------------------
    # 7. Apply complete saved pipeline
    # --------------------------------------------------

    predictions = (

        selected_pipeline

        .transform(raw_test)

        .select(

            *KEY_COLUMNS,

            vector_to_array(

                F.col(PROBABILITY_COLUMN)

            )[1].cast("double").alias(SCORE_COLUMN)
        )
    )

    # Attach labels only after inference.

    scored_test = (

        predictions

        .join(

            test_labels.select(

                *KEY_COLUMNS,

                LABEL_COLUMN
            ),

            KEY_COLUMNS,

            "inner"
        )

        .withColumn(

            "_predicted_churn",

            F.when(

                F.col(SCORE_COLUMN) >= (
                    SELECTED_THRESHOLD
                ),

                1

            ).otherwise(0)
        )

        .persist(StorageLevel.DISK_ONLY)
    )

    print("Materializing TEST prediction results...")

    # --------------------------------------------------
    # 8. Verify TEST scoring completeness
    # --------------------------------------------------

    score_stats = scored_test.agg(

        F.count("*").alias("scored_rows"),

        F.countDistinct(

            F.struct(

                *[

                    F.col(key)

                    for key in KEY_COLUMNS
                ]
            )

        ).alias("unique_keys"),

        F.sum(

            F.when(

                F.col(SCORE_COLUMN).isNull()

                | F.isnan(F.col(SCORE_COLUMN))

                | (F.col(SCORE_COLUMN) < 0.0)

                | (F.col(SCORE_COLUMN) > 1.0),

                1

            ).otherwise(0)

        ).alias("invalid_scores"),

        F.min(SCORE_COLUMN).alias("minimum_score"),

        F.max(SCORE_COLUMN).alias("maximum_score")

    ).first().asDict()

    print("\n=== SCORING COMPLETENESS ===")

    print(score_stats)

    assert score_stats["scored_rows"] == (
        EXPECTED_TEST_ROWS
    )

    assert score_stats["unique_keys"] == (
        EXPECTED_TEST_ROWS
    )

    assert score_stats["invalid_scores"] == 0

    print("TEST scoring completeness: PASSED")

    # --------------------------------------------------
    # 9. Confusion matrix by snapshot
    # --------------------------------------------------

    monthly_counts = (

        scored_test

        .groupBy("as_of_date")

        .agg(

            F.count("*").alias("population"),

            F.sum(

                F.when(

                    (F.col(LABEL_COLUMN) == 1)

                    &

                    (F.col("_predicted_churn") == 1),

                    1

                ).otherwise(0)

            ).alias("tp"),

            F.sum(

                F.when(

                    (F.col(LABEL_COLUMN) == 0)

                    &

                    (F.col("_predicted_churn") == 1),

                    1

                ).otherwise(0)

            ).alias("fp"),

            F.sum(

                F.when(

                    (F.col(LABEL_COLUMN) == 1)

                    &

                    (F.col("_predicted_churn") == 0),

                    1

                ).otherwise(0)

            ).alias("fn"),

            F.sum(

                F.when(

                    (F.col(LABEL_COLUMN) == 0)

                    &

                    (F.col("_predicted_churn") == 0),

                    1

                ).otherwise(0)

            ).alias("tn")
        )

        .orderBy("as_of_date")

        .collect()
    )

    actual_snapshot_counts = {

        str(row["as_of_date"]): int(row["population"])

        for row in monthly_counts
    }

    assert actual_snapshot_counts == (
        EXPECTED_SNAPSHOT_COUNTS
    )

    # --------------------------------------------------
    # 10. Calculate classification metrics
    # --------------------------------------------------

    def safe_divide(numerator, denominator):

        return (

            numerator / denominator

            if denominator > 0

            else 0.0
        )


    def calculate_metrics(

        snapshot,

        tp,

        fp,

        fn,

        tn
    ):

        precision = safe_divide(tp, tp + fp)

        recall = safe_divide(tp, tp + fn)

        f1 = safe_divide(

            2 * precision * recall,

            precision + recall
        )

        f2 = safe_divide(

            5 * precision * recall,

            4 * precision + recall
        )

        population = tp + fp + fn + tn

        return {

            "snapshot": snapshot,

            "population": population,

            "actual_churn": tp + fn,

            "predicted_churn": tp + fp,

            "tp": tp,

            "fp": fp,

            "fn": fn,

            "tn": tn,

            "precision": precision,

            "recall": recall,

            "f1": f1,

            "f2": f2,

            "accuracy": safe_divide(

                tp + tn,

                population
            ),

            "false_negative_rate": safe_divide(

                fn,

                tp + fn
            ),

            "predicted_churn_pct": safe_divide(

                100 * (tp + fp),

                population
            )
        }


    monthly_results = [

        calculate_metrics(

            str(row["as_of_date"]),

            int(row["tp"]),

            int(row["fp"]),

            int(row["fn"]),

            int(row["tn"])
        )

        for row in monthly_counts
    ]

    total_result = calculate_metrics(

        "OVERALL_TEST",

        sum(row["tp"] for row in monthly_results),

        sum(row["fp"] for row in monthly_results),

        sum(row["fn"] for row in monthly_results),

        sum(row["tn"] for row in monthly_results)
    )

    assert total_result["population"] == (
        EXPECTED_TEST_ROWS
    )

    assert total_result["actual_churn"] == (
        label_stats["actual_churn"]
    )

    # --------------------------------------------------
    # 11. Calculate PR-AUC and ROC-AUC
    # --------------------------------------------------

    print("\nCalculating TEST PR-AUC and ROC-AUC...")

    evaluator = BinaryClassificationEvaluator(

        labelCol=LABEL_COLUMN,

        rawPredictionCol=SCORE_COLUMN,

        numBins=1000,

        metricName="areaUnderPR"
    )

    test_pr_auc = evaluator.evaluate(scored_test)

    test_roc_auc = evaluator.evaluate(

        scored_test,

        {

            evaluator.metricName: "areaUnderROC"
        }
    )

    total_result["pr_auc"] = test_pr_auc

    total_result["roc_auc"] = test_roc_auc

    # --------------------------------------------------
    # 12. Compare validation vs independent TEST
    # --------------------------------------------------

    comparison = []

    for metric in [

        "precision",

        "recall",

        "f1",

        "f2",

        "pr_auc",

        "roc_auc",

        "accuracy"
    ]:

        validation_value = float(

            run.data.metrics[metric]
        )

        test_value = float(

            total_result[metric]
        )

        comparison.append({

            "metric": metric,

            "validation": validation_value,

            "independent_test": test_value,

            "difference": (

                test_value - validation_value
            )
        })

    print("\n=== TEST RESULTS BY SNAPSHOT ===")

    display(

        spark.createDataFrame(monthly_results)
    )

    print("\n=== OVERALL INDEPENDENT TEST RESULTS ===")

    display(

        spark.createDataFrame([total_result])
    )

    print("\n=== VALIDATION VS INDEPENDENT TEST ===")

    display(

        spark.createDataFrame(comparison)
    )

    # --------------------------------------------------
    # 13. Business benchmark checks
    # --------------------------------------------------

    benchmark_results = {

        "precision_60_met": (

            total_result["precision"] >= 0.60
        ),

        "recall_70_met": (

            total_result["recall"] >= 0.70
        ),

        "f2_067_met": (

            total_result["f2"] >= 0.67
        ),

        "pr_auc_060_met": (

            test_pr_auc >= 0.60
        ),

        "roc_auc_085_met": (

            test_roc_auc >= 0.85
        )
    }

    print("\n=== INDEPENDENT TEST BENCHMARKS ===")

    print(

        json.dumps(

            benchmark_results,

            indent=2
        )
    )

    # --------------------------------------------------
    # 14. Reverify source table versions
    # --------------------------------------------------

    verify_versions()

    INDEPENDENT_TEST_RESULT = {

        "run_id": RUN_ID,

        "model_uri": MODEL_URI,

        "threshold": SELECTED_THRESHOLD,

        "prediction_horizon_months": 3,

        "test_metrics": total_result,

        "monthly_results": monthly_results,

        "benchmark_results": benchmark_results,

        "test_completed": True,

        "source_level_leakage_audit_completed": False,

        "production_approved": False
    }

    print("\n" + "=" * 80)

    print("INDEPENDENT TEST EVALUATION COMPLETED")

    print("=" * 80)

    print("Selected model: Random Forest")

    print("Prediction horizon: 3 months")

    print("Frozen threshold:", SELECTED_THRESHOLD)

    print("TEST records:", total_result["population"])

    print("Actual churn:", total_result["actual_churn"])

    print("True positives:", total_result["tp"])

    print("False positives:", total_result["fp"])

    print("False negatives:", total_result["fn"])

    print("True negatives:", total_result["tn"])

    print("Precision:", total_result["precision"])

    print("Recall:", total_result["recall"])

    print("F1:", total_result["f1"])

    print("F2:", total_result["f2"])

    print("PR-AUC:", test_pr_auc)

    print("ROC-AUC:", test_roc_auc)

    print(

        "All benchmarks achieved:",

        all(benchmark_results.values())
    )

    print("Reserved QA scored: NO")

    print("Threshold modified: NO")

    print("Models trained: 0")

    print("Models registered: 0")

    print("Tables modified: 0")

    print(

        "Total runtime (minutes):",

        round((time.time() - start_time) / 60, 2)
    )

    print("=" * 80)

finally:

    if scored_test is not None:

        scored_test.unpersist()

    test_labels.unpersist()

    print("Persisted TEST datasets released")
