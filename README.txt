# CELL 69 - HIGH PRECISION CHURN COHORT INVESTIGATION
# Restart independent
# Read-only diagnostic
# VALIDATION population only

import time
import mlflow
import mlflow.spark

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

# ==========================================
# 1. CONFIGURATION
# ==========================================

BASE = "mer_wealth_dev.mer_wealth_mra_mlops"

FEATURE_TABLE = (
    f"{BASE}.member_retention_features_v2"
)

GROUND_TRUTH_TABLE = (
    f"{BASE}.member_retention_ground_truth_1m_2m_3m"
)

SPLIT_TABLE = (
    f"{BASE}."
    "member_retention_temporal_split_assignment_1m_2m_3m"
)

FEATURE_VERSION = 31
GROUND_TRUTH_VERSION = 3
SPLIT_VERSION = 0

RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

MODEL_URI = (
    f"runs:/{RUN_ID}/rf_optuna_full_pipeline"
)

KEYS = ["account_id", "as_of_date"]

EXPECTED_VALIDATION_ROWS = 1750292
EXPECTED_VALIDATION_POSITIVES = 67610

scored = None
validation_data = None

try:

    # ======================================
    # 2. LOAD PREVIOUSLY SAVED RF MODEL
    # ======================================

    print("=== LOADING SAVED MODEL ===")

    saved_run = mlflow.get_run(RUN_ID)

    THRESHOLD = float(
        saved_run.data.params["selected_threshold"]
    )

    print("Model URI:", MODEL_URI)
    print("Selected threshold:", THRESHOLD)

    assert abs(THRESHOLD - 0.036) < 1e-9

    cohort_pipeline = mlflow.spark.load_model(
        MODEL_URI
    )

    assert len(cohort_pipeline.stages) == 6

    cohort_rf = cohort_pipeline.stages[-1]

    LABEL = cohort_rf.getLabelCol()

    numerical_features = list(
        cohort_pipeline.stages[1].getInputCols()
    )

    categorical_features = list(
        cohort_pipeline.stages[2].getInputCols()
    )

    model_features = (
        numerical_features + categorical_features
    )

    assert len(model_features) == 82

    print("Pipeline loading: PASSED")
    print("Raw model features:", len(model_features))

    # ======================================
    # 3. LOAD PINNED SOURCE TABLES
    # ======================================

    features = (
        spark.read
        .option("versionAsOf", FEATURE_VERSION)
        .table(FEATURE_TABLE)
    )

    ground_truth = (
        spark.read
        .option("versionAsOf", GROUND_TRUTH_VERSION)
        .table(GROUND_TRUTH_TABLE)
    )

    assignments = (
        spark.read
        .option("versionAsOf", SPLIT_VERSION)
        .table(SPLIT_TABLE)
    )

    if "horizon_months" in assignments.columns:

        assignments = assignments.filter(
            F.col("horizon_months") == 3
        )

    if "horizon_months" in ground_truth.columns:

        ground_truth = ground_truth.filter(
            F.col("horizon_months") == 3
        )

    validation_keys = (
        assignments
        .filter(
            F.col("split_type") == "VALIDATION"
        )
        .select(*KEYS)
    )

    feature_input = (
        features
        .select(*KEYS, *model_features)
        .withColumn("_feature_matched", F.lit(1))
    )

    truth_input = ground_truth.select(
        *KEYS,
        F.col("target_churn_3m")
         .cast("double")
         .alias(LABEL)
    )

    # ======================================
    # 4. BUILD VALIDATION DATASET
    # ======================================

    validation_data = (
        validation_keys
        .join(feature_input, KEYS, "left")
        .join(truth_input, KEYS, "left")
        .persist(StorageLevel.DISK_ONLY)
    )

    verification = validation_data.agg(

        F.count("*").alias("rows"),

        F.countDistinct(
            F.struct(*KEYS)
        ).alias("unique_keys"),

        F.sum(LABEL).alias("positives"),

        F.sum(
            F.when(
                F.col("_feature_matched").isNull(),
                1
            ).otherwise(0)
        ).alias("unmatched"),

        F.sum(
            F.when(
                F.col(LABEL).isNull() |
                (~F.col(LABEL).isin(0.0, 1.0)),
                1
            ).otherwise(0)
        ).alias("invalid_labels")

    ).first().asDict()

    print("\n=== POPULATION VERIFICATION ===")
    print(verification)

    assert verification["rows"] == \
        EXPECTED_VALIDATION_ROWS

    assert verification["unique_keys"] == \
        EXPECTED_VALIDATION_ROWS

    assert verification["positives"] == \
        EXPECTED_VALIDATION_POSITIVES

    assert verification["unmatched"] == 0
    assert verification["invalid_labels"] == 0

    print("Population verification: PASSED")

    # ======================================
    # 5. SCORE USING SAVED PIPELINE
    # ======================================

    print("\n=== VALIDATION SCORING STARTED ===")

    scored = (
        cohort_pipeline
        .transform(validation_data)
        .withColumn(
            "positive_score",
            vector_to_array("probability")[1]
        )
        .withColumn(
            "predicted_churn",
            F.when(
                F.col("positive_score") >= THRESHOLD,
                1
            ).otherwise(0)
        )
        .select(
            "as_of_date",
            "database_code",
            "member_source",
            "benefit_class",
            LABEL,
            "positive_score",
            "predicted_churn"
        )
        .withColumn(
            "tp",
            F.when(
                (F.col(LABEL) == 1) &
                (F.col("predicted_churn") == 1),
                1
            ).otherwise(0)
        )
        .withColumn(
            "fp",
            F.when(
                (F.col(LABEL) == 0) &
                (F.col("predicted_churn") == 1),
                1
            ).otherwise(0)
        )
        .withColumn(
            "fn",
            F.when(
                (F.col(LABEL) == 1) &
                (F.col("predicted_churn") == 0),
                1
            ).otherwise(0)
        )
        .withColumn(
            "tn",
            F.when(
                (F.col(LABEL) == 0) &
                (F.col("predicted_churn") == 0),
                1
            ).otherwise(0)
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    overall = scored.agg(

        F.count("*").alias("population"),

        F.sum(LABEL).alias("actual_churn"),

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

    assert overall["invalid_scores"] == 0

    assert overall["population"] == \
        EXPECTED_VALIDATION_ROWS

    assert overall["actual_churn"] == \
        EXPECTED_VALIDATION_POSITIVES

    TOTAL_TP = overall["tp"]

    assert TOTAL_TP > 0

    print("\n=== OVERALL VALIDATION PERFORMANCE ===")
    print(overall)

    overall_precision = overall["tp"] / (
        overall["tp"] + overall["fp"]
    )

    overall_recall = overall["tp"] / (
        overall["tp"] + overall["fn"]
    )

    print("Precision:", overall_precision)
    print("Recall:", overall_recall)

    expected_confusion = {
        "tp": 34464,
        "fp": 12678,
        "fn": 33146,
        "tn": 1670004
    }

    if all(
        overall[k] == v
        for k, v in expected_confusion.items()
    ):

        print("Previous RF result reproduction: PASSED")

    else:

        print(
            "WARNING: Previous RF confusion matrix "
            "not reproduced exactly. Review differences."
        )

    validation_data.unpersist()

    # ======================================
    # 6. REUSABLE COHORT SUMMARY
    # ======================================

    def cohort_summary(group_columns):

        result = (
            scored.groupBy(*group_columns)
            .agg(
                F.count("*")
                 .alias("population"),

                F.sum(LABEL)
                 .alias("actual_churn"),

                F.sum("predicted_churn")
                 .alias("predicted_churn"),

                F.sum("tp").alias("tp"),
                F.sum("fp").alias("fp"),
                F.sum("fn").alias("fn"),
                F.sum("tn").alias("tn")
            )
        )

        result = (
            result
            .withColumn(
                "churn_rate_pct",
                F.round(
                    100.0 * F.col("actual_churn")
                    / F.col("population"), 4
                )
            )
            .withColumn(
                "precision_pct",
                F.when(
                    F.col("predicted_churn") > 0,
                    F.round(
                        100.0 * F.col("tp")
                        / F.col("predicted_churn"),
                        4
                    )
                )
            )
            .withColumn(
                "recall_pct",
                F.when(
                    F.col("actual_churn") > 0,
                    F.round(
                        100.0 * F.col("tp")
                        / F.col("actual_churn"),
                        4
                    )
                )
            )
            .withColumn(
                "tp_share_pct",
                F.round(
                    100.0 * F.col("tp") / TOTAL_TP,
                    4
                )
            )
        )

        return result

    # ======================================
    # 7. MONTH-WISE PERFORMANCE
    # ======================================

    print("\n=== MONTH-WISE PERFORMANCE ===")

    monthly_result = cohort_summary(
        ["as_of_date"]
    )

    display(
        monthly_result.orderBy("as_of_date")
    )

    # ======================================
    # 8. DATABASE-WISE PERFORMANCE
    # ======================================

    print("\n=== DATABASE-WISE PERFORMANCE ===")

    database_result = cohort_summary(
        ["database_code"]
    )

    display(
        database_result.orderBy(F.desc("tp"))
    )

    # ======================================
    # 9. MEMBER SOURCE PERFORMANCE
    # ======================================

    print("\n=== MEMBER SOURCE PERFORMANCE ===")

    member_source_result = cohort_summary(
        ["member_source"]
    )

    display(
        member_source_result
        .orderBy(F.desc("tp"))
        .limit(25)
    )

    # ======================================
    # 10. BENEFIT CLASS PERFORMANCE
    # ======================================

    print("\n=== BENEFIT CLASS PERFORMANCE ===")

    benefit_class_result = cohort_summary(
        ["benefit_class"]
    )

    display(
        benefit_class_result
        .orderBy(F.desc("tp"))
        .limit(25)
    )

    # ======================================
    # 11. COMBINED COHORT INVESTIGATION
    # ======================================

    print("\n=== TOP 25 CHURN PREDICTION COHORTS ===")

    combined_result = cohort_summary(
        [
            "as_of_date",
            "database_code",
            "member_source",
            "benefit_class"
        ]
    )

    display(
        combined_result
        .orderBy(F.desc("tp"))
        .limit(25)
    )

    # ======================================
    # 12. HIGH PRECISION COHORTS
    # ======================================

    print("\n=== HIGH PRECISION COHORTS ===")

    high_precision_cohorts = (
        combined_result
        .filter(
            (F.col("precision_pct") >= 95.0) &
            (F.col("predicted_churn") >= 50)
        )
        .orderBy(F.desc("tp"))
    )

    display(
        high_precision_cohorts.limit(25)
    )

    # ======================================
    # 13. FALSE NEGATIVE ANALYSIS
    # ======================================

    print("\n=== TOP 25 MISSED CHURN COHORTS ===")

    display(
        combined_result
        .orderBy(F.desc("fn"))
        .limit(25)
    )

    print("\n" + "=" * 70)
    print("CHURN COHORT INVESTIGATION COMPLETED")
    print("Models loaded: 1")
    print("Models trained: 0")
    print("Models registered: 0")
    print("Tables modified: 0")
    print("Ground truth modified: No")
    print("Independent TEST evaluated: No")

finally:

    if scored is not None:
        scored.unpersist()

    if validation_data is not None:
        validation_data.unpersist()

print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
