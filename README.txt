# CELL 59 - BEHAVIOURAL-ONLY RF SMOKE TEST

import time
import math

from pyspark.sql import functions as F
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    SQLTransformer, Imputer, VectorAssembler
)
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

start_time = time.time()

# =====================================================
# 1. CONFIGURATION
# =====================================================

BASE = "mer_wealth_dev.mer_wealth_mra_mlops"

TRAIN_SAMPLE_FRACTION = 0.05
VALIDATION_SAMPLE_FRACTION = 0.02

SEED = 42

assert len(behavioural_numeric_features) == 73
assert len(behavioural_categorical_features) == 0

selected_numeric = list(behavioural_numeric_features)

label_col = rf_model.getLabelCol()

# =====================================================
# 2. LOAD PINNED DATASETS
# =====================================================

feature_source = (
    spark.read.format("delta")
    .option("versionAsOf", 31)
    .table(f"{BASE}.member_retention_features_v2")
    .select(
        "account_id",
        "as_of_date",
        *raw_features
    )
)

split_source = (
    spark.read.format("delta")
    .option("versionAsOf", 0)
    .table(
        f"{BASE}."
        "member_retention_temporal_split_assignment_1m_2m_3m"
    )
    .select(
        "account_id",
        "as_of_date",
        "split_type",
        F.col("target_churn_3m")
        .cast("double")
        .alias(label_col)
    )
)

# =====================================================
# 3. PREPARE TEMPORAL SAMPLES
# =====================================================

train_keys = (
    split_source
    .filter(F.upper("split_type") == "TRAIN")
    .drop("split_type")
    .sample(False, TRAIN_SAMPLE_FRACTION, SEED)
)

validation_keys = (
    split_source
    .filter(F.upper("split_type") == "VALIDATION")
    .drop("split_type")
    .sample(False, VALIDATION_SAMPLE_FRACTION, SEED)
)

keys = ["account_id", "as_of_date"]

train_raw = train_keys.join(
    feature_source, keys, "inner"
)

validation_raw = validation_keys.join(
    feature_source, keys, "inner"
)

train_smoke = (
    train_raw
    .select(*keys, label_col, *selected_numeric)
    .persist(StorageLevel.DISK_ONLY)
)

validation_smoke = (
    validation_raw
    .select(*keys, label_col, *selected_numeric)
    .persist(StorageLevel.DISK_ONLY)
)

print("=== SMOKE SAMPLE VERIFICATION ===")

try:
    for name, df in [
        ("TRAIN", train_smoke),
        ("VALIDATION", validation_smoke)
    ]:

        stats = df.agg(
            F.count("*").alias("rows"),
            F.sum(
                F.when(F.col(label_col) == 1, 1)
                .otherwise(0)
            ).alias("positives"),
            F.sum(
                F.when(
                    F.col(label_col).isNull() |
                    (~F.col(label_col).isin(0, 1)),
                    1
                ).otherwise(0)
            ).alias("invalid_labels")
        ).first()

        print(name, stats.asDict())

        assert 0 < stats["positives"] < stats["rows"]
        assert stats["invalid_labels"] == 0

    # =====================================================
    # 4. VERIFY MISSING INDICATOR LOGIC
    # =====================================================

    missing_cols = [
        f"{c}__missing_ind"
        for c in selected_numeric
    ]

    def is_missing(c):
        return (
            F.col(c).isNull() |
            F.isnan(F.col(c).cast("double"))
        )

    old_sql_stage = pipeline.stages[0]

    assert type(old_sql_stage).__name__ == "SQLTransformer"

    original_indicator_sample = old_sql_stage.transform(
        train_raw.limit(5000)
    )

    mismatch_checks = [
        F.sum(
            F.when(
                ~F.col(f"{c}__missing_ind").eqNullSafe(
                    F.when(is_missing(c), 1.0)
                    .otherwise(0.0)
                ),
                1
            ).otherwise(0)
        ).alias(c)
        for c in selected_numeric
    ]

    mismatches = (
        original_indicator_sample
        .agg(*mismatch_checks)
        .first()
        .asDict()
    )

    assert all(v == 0 for v in mismatches.values()), \
        "Missing indicator logic differs from original pipeline"

    print("\nMissing indicator parity: PASSED")

    # =====================================================
    # 5. CHECK ALL-MISSING FEATURES IN TRAIN SAMPLE
    # =====================================================

    nonmissing_counts = train_smoke.agg(*[
        F.sum(
            F.when(~is_missing(c), 1).otherwise(0)
        ).alias(c)
        for c in selected_numeric
    ]).first().asDict()

    all_missing = [
        c for c, n in nonmissing_counts.items()
        if n == 0
    ]

    print("All-missing sample features:", all_missing)

    assert not all_missing, (
        "Some rare features are entirely missing in the "
        "smoke sample. Review sample coverage before training."
    )

    # =====================================================
    # 6. BUILD REDUCED PREPROCESSING PIPELINE
    # =====================================================

    indicator_expressions = [
        (
            f"CASE WHEN `{c}` IS NULL "
            f"OR isnan(CAST(`{c}` AS DOUBLE)) "
            f"THEN 1.0 ELSE 0.0 END "
            f"AS `{c}__missing_ind`"
        )
        for c in selected_numeric
    ]

    sql_statement = (
        "SELECT *, " +
        ", ".join(indicator_expressions) +
        " FROM __THIS__"
    )

    behavioural_sql = SQLTransformer(
        statement=sql_statement
    )

    old_imputed_mapping = dict(zip(
        imputer_stage.getInputCols(),
        imputer_stage.getOutputCols()
    ))

    imputed_cols = [
        old_imputed_mapping[c]
        for c in selected_numeric
    ]

    assert math.isnan(imputer_stage.getMissingValue())

    behavioural_imputer = Imputer(
        inputCols=selected_numeric,
        outputCols=imputed_cols,
        strategy=imputer_stage.getStrategy(),
        relativeError=imputer_stage.getRelativeError()
    )

    # Preserve the relative order of retained
    # components from the original VectorAssembler.

    original_assembler = next(
        s for s in pipeline.stages
        if type(s).__name__ == "VectorAssembler"
    )

    retained_components = set(
        imputed_cols + missing_cols
    )

    assembler_inputs = [
        c for c in original_assembler.getInputCols()
        if c in retained_components
    ]

    assert len(assembler_inputs) == 146
    assert set(assembler_inputs) == retained_components

    behavioural_assembler = VectorAssembler(
        inputCols=assembler_inputs,
        outputCol="features",
        handleInvalid=original_assembler.getHandleInvalid()
    )

    # =====================================================
    # 7. RANDOM FOREST CONFIGURATION
    # =====================================================

    # Reuse existing tuned configuration.
    # No Optuna tuning.

    rf_params = {
        "numTrees": 20,
        "maxDepth": 6,
        "maxBins": 64,
        "minInstancesPerNode": 25,
        "featureSubsetStrategy": "sqrt",
        "subsamplingRate": 0.8
    }

    # Preserve additional fitted model parameters
    # wherever available.

    for param in list(rf_params) + [
        "seed",
        "impurity",
        "minInfoGain",
        "minWeightFractionPerNode",
        "bootstrap",
        "maxMemoryInMB"
    ]:

        if (
            rf_model.hasParam(param) and
            rf_model.isDefined(rf_model.getParam(param))
        ):
            rf_params[param] = rf_model.getOrDefault(
                rf_model.getParam(param)
            )

    if (
        rf_model.hasParam("weightCol") and
        rf_model.isDefined(rf_model.getParam("weightCol"))
    ):
        assert not rf_model.getOrDefault(
            rf_model.getParam("weightCol")
        ), "Existing weighted configuration requires review"

    behavioural_rf = RandomForestClassifier(
        featuresCol="features",
        labelCol=label_col,
        **rf_params
    )

    behavioural_pipeline = Pipeline(stages=[
        behavioural_sql,
        behavioural_imputer,
        behavioural_assembler,
        behavioural_rf
    ])

    print("\n=== BEHAVIOURAL MODEL CONFIGURATION ===")
    print("Raw features:", len(selected_numeric))
    print("Pipeline stages:", 4)
    print("Expected vector dimension:", 146)
    print("RF parameters:", rf_params)

    # =====================================================
    # 8. TRAIN SMOKE MODEL
    # =====================================================

    print("\n=== SMOKE TRAINING STARTED ===")

    smoke_model = behavioural_pipeline.fit(train_smoke)

    smoke_rf = smoke_model.stages[-1]

    print("Smoke training: PASSED")
    print("Actual vector dimension:", smoke_rf.numFeatures)

    assert smoke_rf.numFeatures == 146

    # =====================================================
    # 9. VALIDATION SMOKE SCORING
    # =====================================================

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
        scoring_stats = smoke_scores.agg(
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
        print(scoring_stats.asDict())

        assert scoring_stats["invalid_scores"] == 0
        assert scoring_stats["scored_rows"] == \
            validation_smoke.count()

        for metric in ["areaUnderROC", "areaUnderPR"]:

            evaluator = BinaryClassificationEvaluator(
                labelCol=label_col,
                rawPredictionCol="rawPrediction",
                metricName=metric
            )

            print(metric, evaluator.evaluate(smoke_scores))

    finally:
        smoke_scores.unpersist()

    # =====================================================
    # 10. SUMMARY
    # =====================================================

    print("\n" + "=" * 70)
    print("BEHAVIOURAL RANDOM FOREST SMOKE TEST PASSED")
    print("=" * 70)

    print("Raw features:", len(selected_numeric))
    print("Excluded profile features:", 9)
    print("Pipeline stages:", 4)
    print("Vector dimension:", smoke_rf.numFeatures)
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
    train_smoke.unpersist()
    validation_smoke.unpersist()
