# CELL 66 - WEIGHTED BEHAVIOURAL RF SMOKE TRAINING

import time
import numpy as np

from pyspark.sql import functions as F
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

weighted_label = smoke_rf.getLabelCol()
weighted_col = "_behavioural_balanced_weight"

# ==========================================
# Prepare TRAIN and VALIDATION features
# ==========================================

weighted_train = train_smoke
weighted_validation = validation_smoke

# Reuse existing fitted preprocessing only
for stage in smoke_model.stages[:-1]:

    weighted_train = stage.transform(
        weighted_train
    )

    weighted_validation = stage.transform(
        weighted_validation
    )

weighted_train = (
    weighted_train
    .select("features", weighted_label)
    .persist(StorageLevel.DISK_ONLY)
)

weighted_validation = (
    weighted_validation
    .select("features", weighted_label)
    .persist(StorageLevel.DISK_ONLY)
)

try:

    # ======================================
    # Calculate weights from TRAIN only
    # ======================================

    class_counts = {
        float(r[weighted_label]): r["count"]
        for r in weighted_train
        .groupBy(weighted_label)
        .count()
        .collect()
    }

    negative_count = class_counts[0.0]
    positive_count = class_counts[1.0]

    positive_weight = (
        negative_count / positive_count
    )

    print("=== TRAINING CONFIGURATION ===")

    print("Negative records:", negative_count)
    print("Positive records:", positive_count)
    print("Negative weight:", 1.0)
    print("Positive weight:", positive_weight)

    weighted_train_input = weighted_train.withColumn(
        weighted_col,
        F.when(
            F.col(weighted_label) == 1.0,
            F.lit(positive_weight)
        ).otherwise(F.lit(1.0))
    )

    # ======================================
    # Train weighted behavioural model
    # ======================================

    weighted_rf_estimator = RandomForestClassifier(
        featuresCol="features",
        labelCol=weighted_label,
        weightCol=weighted_col,
        numTrees=20,
        maxDepth=6,
        maxBins=64,
        minInstancesPerNode=25,
        featureSubsetStrategy="sqrt",
        subsamplingRate=0.8,
        impurity="gini",
        minInfoGain=0.0,
        bootstrap=True,
        seed=42
    )

    print("\n=== WEIGHTED TRAINING STARTED ===")

    weighted_behavioural_rf = (
        weighted_rf_estimator.fit(
            weighted_train_input
        )
    )

    tree_depths = [
        tree.depth
        for tree in weighted_behavioural_rf.trees
    ]

    trees_with_splits = sum(
        depth > 0 for depth in tree_depths
    )

    print("Tree depths:", tree_depths)

    print(
        "Trees with splits:",
        trees_with_splits,
        "/",
        len(tree_depths)
    )

    print(
        "Non-zero feature importances:",
        int(np.count_nonzero(
            weighted_behavioural_rf
            .featureImportances.toArray()
        ))
    )

    # ======================================
    # Score VALIDATION sample
    # ======================================

    weighted_scores = (
        weighted_behavioural_rf
        .transform(weighted_validation)
        .withColumn(
            "positive_score",
            vector_to_array("probability")[1]
        )
        .select(
            weighted_label,
            "positive_score"
        )
    )

    score_distribution = weighted_scores.agg(
        F.count("*").alias("rows"),
        F.min("positive_score").alias("min_score"),
        F.max("positive_score").alias("max_score"),
        F.avg("positive_score").alias("mean_score"),
        F.countDistinct("positive_score")
         .alias("distinct_scores")
    ).first().asDict()

    print("\n=== VALIDATION SCORE DISTRIBUTION ===")
    print(score_distribution)

    assert trees_with_splits > 0, \
        "Model still has no tree splits"

    assert score_distribution["distinct_scores"] > 1, \
        "Model still produces constant scores"

    # ======================================
    # Validation ranking metrics
    # ======================================

    roc_auc = BinaryClassificationEvaluator(
        labelCol=weighted_label,
        rawPredictionCol="positive_score",
        metricName="areaUnderROC"
    ).evaluate(weighted_scores)

    pr_auc = BinaryClassificationEvaluator(
        labelCol=weighted_label,
        rawPredictionCol="positive_score",
        metricName="areaUnderPR"
    ).evaluate(weighted_scores)

    print("\n=== VALIDATION METRICS ===")

    print("ROC-AUC:", roc_auc)
    print("PR-AUC:", pr_auc)

    # ======================================
    # Threshold analysis on VALIDATION only
    # Includes all distinct score thresholds
    # ======================================

    threshold_df = (
        weighted_scores
        .groupBy("positive_score")
        .agg(
            F.count("*").alias("records"),
            F.sum(weighted_label).alias("positives")
        )
        .toPandas()
        .sort_values(
            "positive_score",
            ascending=False
        )
    )

    total_positives = threshold_df["positives"].sum()

    threshold_df["tp"] = (
        threshold_df["positives"].cumsum()
    )

    threshold_df["predicted_positive"] = (
        threshold_df["records"].cumsum()
    )

    threshold_df["fp"] = (
        threshold_df["predicted_positive"]
        - threshold_df["tp"]
    )

    threshold_df["fn"] = (
        total_positives - threshold_df["tp"]
    )

    threshold_df["precision"] = (
        threshold_df["tp"]
        / threshold_df["predicted_positive"]
    )

    threshold_df["recall"] = (
        threshold_df["tp"] / total_positives
    )

    threshold_df["f2"] = (
        5 * threshold_df["tp"]
        / (
            5 * threshold_df["tp"]
            + 4 * threshold_df["fn"]
            + threshold_df["fp"]
        )
    )

    print("\n=== VALIDATION CHURN BASE RATE ===")

    print(
        total_positives
        / threshold_df["records"].sum()
    )

    eligible_thresholds = threshold_df[
        threshold_df["precision"] >= 0.60
    ]

    print("\n=== BEST RECALL AT PRECISION >= 60% ===")

    if not eligible_thresholds.empty:

        best = eligible_thresholds.sort_values(
            ["recall", "precision"],
            ascending=[False, False]
        ).iloc[0]

        print(best.to_dict())

        print(
            "Recall target met:",
            bool(best["recall"] >= 0.70)
        )

    else:

        print(
            "No threshold satisfies "
            "the 60% precision constraint"
        )

    print("\n=== BEST UNCONSTRAINED F2 ===")

    print(
        threshold_df.sort_values(
            "f2",
            ascending=False
        ).iloc[0].to_dict()
    )

    print("\nWEIGHTED BEHAVIOURAL SMOKE TEST PASSED")

finally:

    weighted_train.unpersist()
    weighted_validation.unpersist()

print("\n" + "=" * 60)

print("Behavioural raw features: 73")
print("Excluded profile features: 9")
print("Full-volume models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")
print("Independent TEST accessed: No")

print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
