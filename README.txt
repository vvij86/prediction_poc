# CELL 67 - WEIGHTED FULL FEATURE RF SMOKE TRAINING

import time
import numpy as np

from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    Imputer,
    StringIndexer,
    OneHotEncoder
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

full_label = smoke_rf.getLabelCol()

full_weight_col = "_behavioural_balanced_weight"

# ==========================================
# Recover original preprocessing configuration
# ==========================================

assert len(pipeline.stages) == 6

original_sql = pipeline.stages[0]
original_imputer = pipeline.stages[1]
original_indexer = pipeline.stages[2]
original_encoder = pipeline.stages[3]
original_assembler = pipeline.stages[4]

assert full_label in train_raw.columns
assert full_label in validation_raw.columns

full_imputer = Imputer(
    inputCols=original_imputer.getInputCols(),
    outputCols=original_imputer.getOutputCols(),
    strategy=original_imputer.getStrategy(),
    relativeError=original_imputer.getRelativeError(),
    missingValue=original_imputer.getMissingValue()
)

full_indexer = StringIndexer(
    inputCols=original_indexer.getInputCols(),
    outputCols=original_indexer.getOutputCols(),
    handleInvalid="keep"
)

if original_indexer.hasParam("stringOrderType"):
    full_indexer.setStringOrderType(
        original_indexer.getOrDefault(
            "stringOrderType"
        )
    )

full_encoder = OneHotEncoder(
    inputCols=original_encoder.getInputCols(),
    outputCols=original_encoder.getOutputCols(),
    dropLast=original_encoder.getDropLast(),
    handleInvalid=original_encoder.getHandleInvalid()
)

full_preprocessor = Pipeline(
    stages=[
        original_sql,
        full_imputer,
        full_indexer,
        full_encoder,
        original_assembler
    ]
)

# ==========================================
# Verify sample populations
# ==========================================

full_train_raw = train_raw.persist(
    StorageLevel.DISK_ONLY
)

full_validation_raw = validation_raw.persist(
    StorageLevel.DISK_ONLY
)

full_train = None
full_validation = None

try:

    train_summary = full_train_raw.agg(
        F.count("*").alias("rows"),
        F.sum(full_label).alias("positives")
    ).first().asDict()

    validation_summary = full_validation_raw.agg(
        F.count("*").alias("rows"),
        F.sum(full_label).alias("positives")
    ).first().asDict()

    print("=== POPULATION VERIFICATION ===")

    print("TRAIN:", train_summary)
    print("VALIDATION:", validation_summary)

    assert train_summary["rows"] == 415265
    assert train_summary["positives"] == 10511

    assert validation_summary["rows"] == 35227
    assert validation_summary["positives"] == 1299

    print("Population verification: PASSED")

    full_positive_weight = (
        train_summary["rows"]
        - train_summary["positives"]
    ) / train_summary["positives"]

    print("Positive class weight:", full_positive_weight)

    # ======================================
    # Fit preprocessing on TRAIN only
    # ======================================

    print("\n=== PREPROCESSING STARTED ===")

    full_preprocessor_model = (
        full_preprocessor.fit(full_train_raw)
    )

    full_train = (
        full_preprocessor_model
        .transform(full_train_raw)
        .select("features", full_label)
        .withColumn(
            full_weight_col,
            F.when(
                F.col(full_label) == 1.0,
                F.lit(full_positive_weight)
            ).otherwise(F.lit(1.0))
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    full_validation = (
        full_preprocessor_model
        .transform(full_validation_raw)
        .select("features", full_label)
        .persist(StorageLevel.DISK_ONLY)
    )

    print(
        "Feature vector dimension:",
        full_train.select("features")
        .first()["features"].size
    )

    # ======================================
    # Reuse exact RF estimator parameters
    # from Cell 66
    # ======================================

    full_weighted_estimator = (
        weighted_rf_estimator.copy({})
    )

    print("\n=== WEIGHTED RF TRAINING STARTED ===")

    full_weighted_rf = (
        full_weighted_estimator.fit(full_train)
    )

    full_tree_depths = [
        tree.depth
        for tree in full_weighted_rf.trees
    ]

    print("Tree depths:", full_tree_depths)

    print(
        "Trees with splits:",
        sum(d > 0 for d in full_tree_depths),
        "/ 20"
    )

    print(
        "Non-zero feature importances:",
        int(np.count_nonzero(
            full_weighted_rf
            .featureImportances.toArray()
        ))
    )

    # ======================================
    # Validation metrics
    # ======================================

    full_scores = (
        full_weighted_rf.transform(full_validation)
        .withColumn(
            "positive_score",
            vector_to_array("probability")[1]
        )
        .select(full_label, "positive_score")
    )

    full_score_summary = full_scores.agg(
        F.count("*").alias("rows"),
        F.min("positive_score").alias("min_score"),
        F.max("positive_score").alias("max_score"),
        F.avg("positive_score").alias("mean_score"),
        F.countDistinct("positive_score")
         .alias("distinct_scores")
    ).first().asDict()

    print("\n=== SCORE DISTRIBUTION ===")
    print(full_score_summary)

    full_roc_auc = BinaryClassificationEvaluator(
        labelCol=full_label,
        rawPredictionCol="positive_score",
        metricName="areaUnderROC"
    ).evaluate(full_scores)

    full_pr_auc = BinaryClassificationEvaluator(
        labelCol=full_label,
        rawPredictionCol="positive_score",
        metricName="areaUnderPR"
    ).evaluate(full_scores)

    # ======================================
    # Threshold analysis
    # ======================================

    full_threshold_df = (
        full_scores.groupBy("positive_score")
        .agg(
            F.count("*").alias("records"),
            F.sum(full_label).alias("positives")
        )
        .toPandas()
        .sort_values(
            "positive_score",
            ascending=False
        )
    )

    full_total_positives = (
        full_threshold_df["positives"].sum()
    )

    full_threshold_df["tp"] = (
        full_threshold_df["positives"].cumsum()
    )

    full_threshold_df["predicted_positive"] = (
        full_threshold_df["records"].cumsum()
    )

    full_threshold_df["fp"] = (
        full_threshold_df["predicted_positive"]
        - full_threshold_df["tp"]
    )

    full_threshold_df["fn"] = (
        full_total_positives
        - full_threshold_df["tp"]
    )

    full_threshold_df["precision"] = (
        full_threshold_df["tp"]
        / full_threshold_df["predicted_positive"]
    )

    full_threshold_df["recall"] = (
        full_threshold_df["tp"]
        / full_total_positives
    )

    full_threshold_df["f2"] = (
        5 * full_threshold_df["tp"]
        / (
            5 * full_threshold_df["tp"]
            + 4 * full_threshold_df["fn"]
            + full_threshold_df["fp"]
        )
    )

    full_eligible = full_threshold_df[
        full_threshold_df["precision"] >= 0.60
    ]

    print("\n=== BEST RECALL AT PRECISION >= 60% ===")

    if not full_eligible.empty:

        print(
            full_eligible.sort_values(
                ["recall", "precision"],
                ascending=[False, False]
            ).iloc[0].to_dict()
        )

    else:

        print("Precision constraint not satisfied")

    print("\n=== BEST UNCONSTRAINED F2 ===")

    print(
        full_threshold_df.sort_values(
            "f2",
            ascending=False
        ).iloc[0].to_dict()
    )

    # ======================================
    # Final comparison with Cell 66
    # ======================================

    print("\n=== WEIGHTED RF COMPARISON ===")

    print("73-FEATURE BEHAVIOURAL MODEL")
    print("ROC-AUC:", roc_auc)
    print("PR-AUC:", pr_auc)
    print("Best F2:", threshold_df["f2"].max())

    print("\n82-FEATURE FULL MODEL")
    print("ROC-AUC:", full_roc_auc)
    print("PR-AUC:", full_pr_auc)
    print("Best F2:", full_threshold_df["f2"].max())

    print(
        "\nROC-AUC difference:",
        full_roc_auc - roc_auc
    )

    print(
        "PR-AUC difference:",
        full_pr_auc - pr_auc
    )

    print(
        "F2 difference:",
        full_threshold_df["f2"].max()
        - threshold_df["f2"].max()
    )

finally:

    full_train_raw.unpersist()
    full_validation_raw.unpersist()

    if full_train is not None:
        full_train.unpersist()

    if full_validation is not None:
        full_validation.unpersist()

print("\n" + "=" * 60)
print("WEIGHTED FULL FEATURE SMOKE COMPLETED")
print("Full-volume models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")
print("Independent TEST accessed: No")
print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
