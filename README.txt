# CELL 76
# THREE-FOLD XGBOOST CANDIDATE TEST EVALUATION

import time
import pandas as pd

from pyspark.sql import functions as F

from pyspark.ml.functions import vector_to_array

from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)

from pyspark import StorageLevel

start_time = time.time()

EXPECTED_ROWS = 1689119
EXPECTED_POSITIVES = 23990

TEST_LABEL = "_cv_label"
TEST_SCORE = "_cv_test_score"

cv_test_scores = None


# =================================================
# 1. SESSION AND MODEL VERIFICATION
# =================================================

print("=== CV MODEL VERIFICATION ===")

assert globals().get("cv_final_model") is not None, (
    "Fold 3 model not available. "
    "Do not rerun all folds. Check notebook session."
)

assert globals().get("CV_SELECTED_THRESHOLD") is not None

assert "lr_test_data" in globals(), (
    "Previously verified TEST dataset unavailable"
)

assert "raw_features" in globals()

assert len(raw_features) == 82

assert abs(
    float(CV_SELECTED_THRESHOLD) - 0.64
) < 1e-9, (
    "Unexpected validation-selected threshold"
)

FINAL_THRESHOLD = float(
    CV_SELECTED_THRESHOLD
)

print("Model: XGBOOST_TEMPORAL_CV")
print("Model retained: Yes")
print("Raw feature count:", len(raw_features))
print("Selected threshold:", FINAL_THRESHOLD)

print(
    "Pipeline stages:",
    len(cv_final_model.stages)
)

for i, stage in enumerate(
    cv_final_model.stages
):

    print(i, type(stage).__name__)


# =================================================
# 2. PREPARE SAME TEST POPULATION
# =================================================

print("\n=== TEST PREPARATION ===")

cv_test_data = lr_test_data.select(
    "account_id",
    "as_of_date",
    *raw_features,

    F.col(
        "_comparison_actual_churn"
    ).cast("double").alias(TEST_LABEL)
)

population_check = cv_test_data.agg(

    F.count("*").alias("rows"),

    F.countDistinct(
        "account_id",
        "as_of_date"
    ).alias("unique_keys"),

    F.sum(
        TEST_LABEL
    ).alias("positives"),

    F.sum(
        F.when(
            F.col(TEST_LABEL).isin(0, 1),
            0
        ).otherwise(1)
    ).alias("invalid_labels")

).first().asDict()

print(population_check)

assert population_check["rows"] == EXPECTED_ROWS

assert population_check["unique_keys"] == EXPECTED_ROWS

assert (
    population_check["positives"]
    == EXPECTED_POSITIVES
)

assert population_check["invalid_labels"] == 0

print("TEST population verification: PASSED")


# =================================================
# 3. DISTRIBUTED TEST SCORING
# =================================================

try:

    print("\n=== FULL TEST SCORING STARTED ===")

    cv_test_scores = (

        cv_final_model.transform(
            cv_test_data
        )

        .select(

            "account_id",
            "as_of_date",
            F.col(TEST_LABEL),

            F.when(
                F.col("probability").isNotNull(),

                vector_to_array(
                    F.col("probability")
                )[1]

            ).cast("double").alias(TEST_SCORE)

        )

        .persist(
            StorageLevel.MEMORY_AND_DISK
        )

    )

    score_check = cv_test_scores.agg(

        F.count("*").alias("rows"),

        F.min(
            TEST_SCORE
        ).alias("min_score"),

        F.max(
            TEST_SCORE
        ).alias("max_score"),

        F.avg(
            TEST_SCORE
        ).alias("mean_score"),

        F.sum(
            F.when(
                F.col(TEST_SCORE).isNull()
                | F.isnan(F.col(TEST_SCORE))
                | (F.col(TEST_SCORE) < 0)
                | (F.col(TEST_SCORE) > 1),
                1
            ).otherwise(0)
        ).alias("invalid_scores")

    ).first().asDict()

    print(score_check)

    assert score_check["rows"] == EXPECTED_ROWS

    assert score_check["invalid_scores"] == 0

    print("TEST scoring: PASSED")


    # =============================================
    # 4. THRESHOLD-INDEPENDENT PERFORMANCE
    # =============================================

    print("\n=== TEST AUC METRICS ===")

    cv_test_roc_auc = BinaryClassificationEvaluator(
        labelCol=TEST_LABEL,
        rawPredictionCol=TEST_SCORE,
        metricName="areaUnderROC"
    ).evaluate(cv_test_scores)

    cv_test_pr_auc = BinaryClassificationEvaluator(
        labelCol=TEST_LABEL,
        rawPredictionCol=TEST_SCORE,
        metricName="areaUnderPR"
    ).evaluate(cv_test_scores)

    print("ROC-AUC:", cv_test_roc_auc)

    print("PR-AUC:", cv_test_pr_auc)


    # =============================================
    # 5. APPLY FROZEN VALIDATION THRESHOLD
    # =============================================

    print("\n=== CLASSIFICATION PERFORMANCE ===")

    predicted_churn = (
        F.col(TEST_SCORE) >= FINAL_THRESHOLD
    )

    actual_positive = (
        F.col(TEST_LABEL) == 1
    )

    actual_negative = (
        F.col(TEST_LABEL) == 0
    )

    cv_counts = cv_test_scores.agg(

        F.sum(
            F.when(
                predicted_churn & actual_positive,
                1
            ).otherwise(0)
        ).alias("tp"),

        F.sum(
            F.when(
                predicted_churn & actual_negative,
                1
            ).otherwise(0)
        ).alias("fp"),

        F.sum(
            F.when(
                ~predicted_churn & actual_positive,
                1
            ).otherwise(0)
        ).alias("fn"),

        F.sum(
            F.when(
                ~predicted_churn & actual_negative,
                1
            ).otherwise(0)
        ).alias("tn")

    ).first().asDict()


    # =============================================
    # 6. METRIC CALCULATION
    # =============================================

    def make_test_result(
        model,
        threshold,
        tp,
        fp,
        fn,
        tn,
        roc_auc,
        pr_auc
    ):

        precision = (
            tp / (tp + fp)
            if tp + fp > 0
            else 0.0
        )

        recall = (
            tp / (tp + fn)
            if tp + fn > 0
            else 0.0
        )

        f2 = (
            5 * tp
            / (5 * tp + 4 * fn + fp)

            if 5 * tp + 4 * fn + fp > 0

            else 0.0
        )

        return {

            "model": model,

            "threshold": threshold,

            "population": tp + fp + fn + tn,

            "actual_churn": tp + fn,

            "predicted_churn": tp + fp,

            "tp": tp,

            "fp": fp,

            "fn": fn,

            "tn": tn,

            "precision": precision,

            "recall": recall,

            "missed_churn_pct":
                100 * (1 - recall),

            "f2": f2,

            "roc_auc": roc_auc,

            "pr_auc": pr_auc,

            "both_targets_met": (
                precision >= 0.60
                and recall >= 0.70
            )
        }


    cv_test_result = make_test_result(

        "XGBOOST_TEMPORAL_CV",

        FINAL_THRESHOLD,

        cv_counts["tp"],

        cv_counts["fp"],

        cv_counts["fn"],

        cv_counts["tn"],

        cv_test_roc_auc,

        cv_test_pr_auc

    )

    assert (
        cv_test_result["population"]
        == EXPECTED_ROWS
    )

    assert (
        cv_test_result["actual_churn"]
        == EXPECTED_POSITIVES
    )

    for key, value in cv_test_result.items():

        print(f"{key}: {value}")


    # =============================================
    # 7. MONTH-WISE PERFORMANCE
    # =============================================

    print("\n=== MONTH-WISE TEST PERFORMANCE ===")

    monthly_result = cv_test_scores.groupBy(
        "as_of_date"
    ).agg(

        F.count("*").alias("population"),

        F.sum(
            TEST_LABEL
        ).alias("actual_churn"),

        F.sum(
            F.when(
                predicted_churn & actual_positive,
                1
            ).otherwise(0)
        ).alias("tp"),

        F.sum(
            F.when(
                predicted_churn & actual_negative,
                1
            ).otherwise(0)
        ).alias("fp"),

        F.sum(
            F.when(
                ~predicted_churn & actual_positive,
                1
            ).otherwise(0)
        ).alias("fn"),

        F.sum(
            F.when(
                ~predicted_churn & actual_negative,
                1
            ).otherwise(0)
        ).alias("tn")

    ).withColumn(

        "precision_pct",

        F.when(
            F.col("tp") + F.col("fp") > 0,

            F.round(
                100 * F.col("tp")
                / (
                    F.col("tp")
                    + F.col("fp")
                ),
                4
            )
        ).otherwise(0.0)

    ).withColumn(

        "recall_pct",

        F.when(
            F.col("actual_churn") > 0,

            F.round(
                100 * F.col("tp")
                / F.col("actual_churn"),
                4
            )
        ).otherwise(0.0)

    ).orderBy(
        "as_of_date"
    )

    display(monthly_result)


    # =============================================
    # 8. EXISTING MODEL COMPARISON
    # =============================================

    old_xgb_result = make_test_result(

        "OPTUNA_XGBOOST",

        0.845,

        2257,

        46789,

        21733,

        1618340,

        0.7709453315200927,

        0.03673696240404125

    )

    rf_result = make_test_result(

        "OPTUNA_RANDOM_FOREST",

        0.036,

        618,

        2678,

        23372,

        1662451,

        0.6183286226049728,

        0.03601580324032222

    )

    lr_result = make_test_result(

        "TUNED_LOGISTIC_REGRESSION",

        0.25,

        162,

        197,

        23828,

        1664932,

        0.7291159593536704,

        0.04433471527858782

    )

    final_comparison_pdf = pd.DataFrame([

        cv_test_result,

        old_xgb_result,

        rf_result,

        lr_result

    ]).sort_values(

        "f2",

        ascending=False

    )

    print("\n=== FINAL MODEL COMPARISON ===")

    display(final_comparison_pdf)

    print(
        final_comparison_pdf.to_string(
            index=False,
            float_format=lambda x: f"{x:.6f}"
        )
    )


    # =============================================
    # 9. IMPROVEMENT AGAINST PREVIOUS XGBOOST
    # =============================================

    print("\n=== NEW VS PREVIOUS XGBOOST ===")

    print(

        "Additional churn records detected:",

        cv_test_result["tp"]
        - old_xgb_result["tp"]

    )

    print(

        "False negatives reduced by:",

        old_xgb_result["fn"]
        - cv_test_result["fn"]

    )

    print(

        "Additional false positives:",

        cv_test_result["fp"]
        - old_xgb_result["fp"]

    )

    print(

        "Recall change (percentage points):",

        round(

            100 * (
                cv_test_result["recall"]
                - old_xgb_result["recall"]
            ),

            4
        )
    )

    print(

        "Precision change (percentage points):",

        round(

            100 * (
                cv_test_result["precision"]
                - old_xgb_result["precision"]
            ),

            4
        )
    )

    print(

        "F2 change:",

        round(

            cv_test_result["f2"]
            - old_xgb_result["f2"],

            6
        )
    )


    # =============================================
    # 10. FINAL STATUS
    # =============================================

    print("\n" + "=" * 70)

    print(
        "TEMPORAL CV XGBOOST TEST EVALUATION COMPLETED"
    )

    print("Models trained: 0")
    print("Models registered: 0")
    print("Tables modified: 0")
    print("Ground truth modified: No")
    print("Threshold retuning performed: No")
    print("Reserved QA evaluated: No")

    print(
        "CV model retained in session:",
        cv_final_model is not None
    )

finally:

    if cv_test_scores is not None:

        cv_test_scores.unpersist()

    print(

        "Total runtime (minutes):",

        round(

            (
                time.time() - start_time
            ) / 60,

            2
        )
    )
