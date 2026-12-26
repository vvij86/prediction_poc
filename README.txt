# CELL 70 - HISTORICAL COHORT AND MODEL SENSITIVITY
# Read-only diagnostic
# TRAIN and VALIDATION only

import time

from pyspark.sql import functions as F
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)
from pyspark import StorageLevel

start_time = time.time()

TARGET_COHORT = "ST000_EMPLOYER_RESTRICTED_HOLDING"

OTHER_HOLDING = "OTHER_HOLDING"

OTHER_ACCOUNTS = "OTHER_ACCOUNTS"

historical_data = None
sensitivity_scores = None

# ==========================================
# 1. DEFINE COHORT CLASSIFICATION
# ==========================================

def classify_cohort(df):

    target_condition = (
        (F.col("database_code") == "ST000") &
        (F.col("member_source") == "Employer") &
        (
            F.col("benefit_class") ==
            "Mercer SmartSuper - Restricted Holding"
        )
    )

    holding_condition = (
        F.coalesce(
            F.lower(F.col("benefit_class")),
            F.lit("")
        ).contains("holding")
    )

    return df.withColumn(
        "_diagnostic_cohort",

        F.when(
            target_condition,
            TARGET_COHORT
        )
        .when(
            holding_condition,
            OTHER_HOLDING
        )
        .otherwise(OTHER_ACCOUNTS)
    )


try:

    # ======================================
    # 2. HISTORICAL POPULATION
    # ======================================

    print("=== HISTORICAL COHORT ANALYSIS ===")

    historical_keys = (
        assignments
        .filter(
            F.col("split_type").isin(
                "TRAIN", "VALIDATION"
            )
        )
        .select(
            *KEYS,
            "split_type"
        )
    )

    historical_features = (
        features
        .select(
            *KEYS,
            "database_code",
            "member_source",
            "benefit_class"
        )
        .withColumn("_matched", F.lit(1))
    )

    historical_truth = ground_truth.select(
        *KEYS,

        F.col("target_churn_3m")
         .cast("double")
         .alias(LABEL)
    )

    historical_data = (
        historical_keys
        .join(historical_features, KEYS, "left")
        .join(historical_truth, KEYS, "left")
    )

    historical_data = (
        classify_cohort(historical_data)
        .persist(StorageLevel.DISK_ONLY)
    )

    # ======================================
    # 3. POPULATION VERIFICATION
    # ======================================

    population = (
        historical_data
        .groupBy("split_type")
        .agg(

            F.count("*").alias("population"),

            F.sum(LABEL).alias("actual_churn"),

            F.sum(
                F.when(
                    F.col("_matched").isNull(), 1
                ).otherwise(0)
            ).alias("unmatched"),

            F.sum(
                F.when(
                    F.col(LABEL).isNull() |
                    (~F.col(LABEL).isin(0.0, 1.0)),
                    1
                ).otherwise(0)
            ).alias("invalid_labels")
        )
        .collect()
    )

    expected_population = {
        "TRAIN": 8298008,
        "VALIDATION": 1750292
    }

    print("\n=== POPULATION VERIFICATION ===")

    for r in population:

        print(r.asDict())

        assert r["population"] == \
            expected_population[r["split_type"]]

        assert r["unmatched"] == 0

        assert r["invalid_labels"] == 0

    print("Population verification: PASSED")

    # ======================================
    # 4. MONTHLY HISTORICAL COHORT SUMMARY
    # ======================================

    historical_monthly = (
        historical_data
        .groupBy(
            "split_type",
            "as_of_date",
            "_diagnostic_cohort"
        )
        .agg(
            F.count("*").alias("population"),

            F.sum(LABEL).alias("actual_churn")
        )
        .withColumn(
            "churn_rate_pct",

            F.round(
                100.0 * F.col("actual_churn")
                / F.col("population"),
                4
            )
        )
    )

    print("\n=== DOMINANT COHORT MONTHLY HISTORY ===")

    display(
        historical_monthly
        .filter(
            F.col("_diagnostic_cohort") ==
            TARGET_COHORT
        )
        .orderBy("as_of_date")
    )

    print("\n=== ALL COHORTS MONTHLY COMPARISON ===")

    display(
        historical_monthly.orderBy(
            "as_of_date",
            "_diagnostic_cohort"
        )
    )

    print("\n=== TRAIN AND VALIDATION COHORT SUMMARY ===")

    historical_summary = (
        historical_data
        .groupBy(
            "split_type",
            "_diagnostic_cohort"
        )
        .agg(
            F.count("*").alias("population"),

            F.sum(LABEL).alias("actual_churn")
        )
        .withColumn(
            "churn_rate_pct",

            F.round(
                100.0 * F.col("actual_churn")
                / F.col("population"),
                4
            )
        )
    )

    display(
        historical_summary.orderBy(
            "split_type",
            "_diagnostic_cohort"
        )
    )

    historical_data.unpersist()

    # ======================================
    # 5. REUSE CELL 69 MODEL SCORES
    # ======================================

    print("\n=== PREPARING MODEL SENSITIVITY ANALYSIS ===")

    sensitivity_scores = (
        classify_cohort(scored)
        .persist(StorageLevel.DISK_ONLY)
    )

    score_count = sensitivity_scores.count()

    assert score_count == 1750292

    print("Validation scored records:", score_count)

    # ======================================
    # 6. EVALUATION FUNCTION
    # ======================================

    def evaluate_population(name, df):

        summary = df.agg(

            F.count("*").alias("population"),

            F.sum(LABEL).alias("actual_churn"),

            F.sum("predicted_churn")
             .alias("predicted_churn"),

            F.sum("tp").alias("tp"),

            F.sum("fp").alias("fp"),

            F.sum("fn").alias("fn"),

            F.sum("tn").alias("tn")

        ).first().asDict()

        tp = summary["tp"]
        fp = summary["fp"]
        fn = summary["fn"]

        precision = (
            tp / (tp + fp)
            if tp + fp > 0 else None
        )

        recall = (
            tp / (tp + fn)
            if tp + fn > 0 else None
        )

        f2 = (
            5 * tp / (5 * tp + 4 * fn + fp)
            if 5 * tp + 4 * fn + fp > 0
            else None
        )

        roc_auc = None
        pr_auc = None

        if (
            summary["actual_churn"] > 0
            and summary["actual_churn"]
                < summary["population"]
        ):

            roc_auc = (
                BinaryClassificationEvaluator(
                    labelCol=LABEL,

                    rawPredictionCol="positive_score",

                    metricName="areaUnderROC"
                ).evaluate(df)
            )

            pr_auc = (
                BinaryClassificationEvaluator(
                    labelCol=LABEL,

                    rawPredictionCol="positive_score",

                    metricName="areaUnderPR"
                ).evaluate(df)
            )

        result = {
            "evaluation": name,

            **summary,

            "churn_base_rate": (
                summary["actual_churn"]
                / summary["population"]
            ),

            "precision": precision,
            "recall": recall,
            "f2": f2,
            "roc_auc": roc_auc,
            "pr_auc": pr_auc
        }

        print("\n" + "=" * 60)
        print("EVALUATION:", name)

        for key, value in result.items():

            print(f"{key}: {value}")

        return result

    # ======================================
    # 7. EVALUATE DIFFERENT POPULATIONS
    # ======================================

    sensitivity_results = []

    sensitivity_results.append(

        evaluate_population(
            "A_FULL_VALIDATION",

            sensitivity_scores
        )
    )

    sensitivity_results.append(

        evaluate_population(
            "B_DOMINANT_COHORT_ONLY",

            sensitivity_scores.filter(
                F.col("_diagnostic_cohort") ==
                TARGET_COHORT
            )
        )
    )

    sensitivity_results.append(

        evaluate_population(
            "C_WITHOUT_DOMINANT_COHORT",

            sensitivity_scores.filter(
                F.col("_diagnostic_cohort") !=
                TARGET_COHORT
            )
        )
    )

    sensitivity_results.append(

        evaluate_population(
            "D_WITHOUT_HOLDING_COHORTS",

            sensitivity_scores.filter(
                F.col("_diagnostic_cohort") ==
                OTHER_ACCOUNTS
            )
        )
    )

    # ======================================
    # 8. FINAL COMPARISON
    # ======================================

    import pandas as pd

    sensitivity_comparison = pd.DataFrame(
        sensitivity_results
    )

    print("\n=== FINAL SENSITIVITY COMPARISON ===")

    display(sensitivity_comparison)

    print(
        sensitivity_comparison.to_string(
            index=False
        )
    )

    print("\n" + "=" * 70)
    print("COHORT SENSITIVITY ANALYSIS COMPLETED")

    print("Models trained: 0")
    print("Models registered: 0")
    print("Tables modified: 0")
    print("Ground truth modified: No")
    print("Eligibility rules modified: No")
    print("Independent TEST evaluated: No")

finally:

    if historical_data is not None:
        historical_data.unpersist()

    if sensitivity_scores is not None:
        sensitivity_scores.unpersist()

print(
    "Runtime (minutes):",

    round(
        (time.time() - start_time) / 60, 2
    )
)
