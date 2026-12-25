# CELL 61 - RESUME BEHAVIOURAL RF SMOKE TRAINING

import time
from pyspark.sql import functions as F
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

start_time = time.time()

# =====================================================
# 1. VERIFY ORIGINAL WEIGHT CONFIGURATION
# =====================================================

logged_params = original_run.data.params

assert logged_params["class_weighting"] == "unweighted"

assert float(
    logged_params["class_weight_negative"]
) == 1.0

assert float(
    logged_params["class_weight_positive"]
) == 1.0

weight_col = rf_model.getWeightCol()

print("Original weight configuration: VERIFIED")
print("Weight column:", weight_col)
print("Both class weights: 1.0")

# =====================================================
# 2. REUSE ORIGINAL RF PARAMETERS
# =====================================================

behavioural_rf_params = dict(rf_params)

behavioural_rf_params["weightCol"] = weight_col
behavioural_rf_params["seed"] = 42

behavioural_rf = RandomForestClassifier(
    featuresCol="features",
    labelCol=label_col,
    **behavioural_rf_params
)

behavioural_pipeline = Pipeline(stages=[
    behavioural_sql,
    behavioural_imputer,
    behavioural_assembler,
    behavioural_rf
])

print("\n=== SMOKE MODEL CONFIGURATION ===")

print("Raw numerical features:", len(selected_numeric))
print("Pipeline stages:", len(behavioural_pipeline.getStages()))
print("Expected vector dimension:", 146)
print("RF parameters:", behavioural_rf_params)

# =====================================================
# 3. RESTORE SAMPLES
# =====================================================

weighted_train_smoke = (
    train_smoke
    .withColumn(weight_col, F.lit(1.0))
    .persist(StorageLevel.DISK_ONLY)
)

validation_smoke = (
    validation_smoke
    .persist(StorageLevel.DISK_ONLY)
)

try:

    train_count = weighted_train_smoke.count()
    validation_count = validation_smoke.count()

    print("\nTRAIN sample:", train_count)
    print("VALIDATION sample:", validation_count)

    assert train_count > 0
    assert validation_count > 0

    # =================================================
    # 4. TRAIN SMOKE MODEL
    # =================================================

    print("\n=== BEHAVIOURAL SMOKE TRAINING STARTED ===")

    smoke_model = behavioural_pipeline.fit(
        weighted_train_smoke
    )

    smoke_rf = smoke_model.stages[-1]

    print("Smoke training: PASSED")
    print("Actual vector dimension:", smoke_rf.numFeatures)

    assert smoke_rf.numFeatures == 146

    # =================================================
    # 5. VALIDATION SCORING
    # =================================================

    # Validation is intentionally scored without
    # a weight column, as in future batch inference.

    smoke_scores = (
        smoke_model.transform(validation_smoke)
        .select(
            label_col,
            "rawPrediction",
            vector_to_array(
                F.col("probability")
            )[1].alias("churn_score")
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    try:

        stats = smoke_scores.agg(
            F.count("*").alias("scored_rows"),

            F.min("churn_score").alias("min_score"),

            F.max("churn_score").alias("max_score"),

            F.avg("churn_score").alias("mean_score"),

            F.sum(
                F.when(
                    F.col("churn_score").isNull() |
                    F.isnan("churn_score") |
                    (F.col("churn_score") < 0) |
                    (F.col("churn_score") > 1),
                    1
                ).otherwise(0)
            ).alias("invalid_scores")

        ).first()

        print("\n=== SCORING VERIFICATION ===")
        print(stats.asDict())

        assert stats["invalid_scores"] == 0
        assert stats["scored_rows"] == validation_count

        # =============================================
        # 6. PRELIMINARY VALIDATION METRICS
        # =============================================

        roc_auc = BinaryClassificationEvaluator(
            labelCol=label_col,
            rawPredictionCol="rawPrediction",
            metricName="areaUnderROC"
        ).evaluate(smoke_scores)

        pr_auc = BinaryClassificationEvaluator(
            labelCol=label_col,
            rawPredictionCol="rawPrediction",
            metricName="areaUnderPR"
        ).evaluate(smoke_scores)

        print("\n=== PRELIMINARY SMOKE METRICS ===")

        print("ROC-AUC:", roc_auc)
        print("PR-AUC:", pr_auc)

    finally:
        smoke_scores.unpersist()

    # =================================================
    # 7. SUMMARY
    # =================================================

    print("\n" + "=" * 70)
    print("BEHAVIOURAL RANDOM FOREST SMOKE TEST PASSED")
    print("=" * 70)

    print("Training sample:", train_count)
    print("Validation sample:", validation_count)
    print("Excluded profile features: 9")
    print("Retained raw features: 73")
    print("Transformed dimension:", smoke_rf.numFeatures)
    print("Pipeline stages: 4")
    print("Class weighting: Unweighted (1.0 / 1.0)")
    print("Smoke models trained: 1")
    print("Full-volume models trained: 0")
    print("Independent TEST accessed: No")
    print("Models registered: 0")
    print("Tables modified: 0")

    print(
        "Runtime (minutes):",
        round((time.time() - start_time) / 60, 2)
    )

finally:
    weighted_train_smoke.unpersist()
    validation_smoke.unpersist()
