# CELL 62 - CONSTANT PREDICTION DIAGNOSTIC

import numpy as np

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array
from pyspark.ml.stat import Summarizer
from pyspark import StorageLevel

# =====================================================
# 1. INSPECT RANDOM FOREST TREES
# =====================================================

print("=== RANDOM FOREST TREE STRUCTURE ===")

tree_depths = [
    tree.depth for tree in smoke_rf.trees
]

tree_nodes = [
    tree.numNodes for tree in smoke_rf.trees
]

print("Number of trees:", len(tree_depths))
print("Tree depths:", tree_depths)
print("Tree node counts:", tree_nodes)

print(
    "Trees without splits:",
    sum(depth == 0 for depth in tree_depths)
)

importances = smoke_rf.featureImportances.toArray()

print(
    "Non-zero feature importances:",
    int(np.count_nonzero(importances))
)

# =====================================================
# 2. CHECK TRAINING FEATURE VARIABILITY
# =====================================================

probe = (
    smoke_model.transform(
        train_smoke.sample(False, 0.10, 42)
    )
    .withColumn(
        "_probe_vector",
        vector_to_array("features")
    )
    .withColumn(
        "_probe_score",
        vector_to_array("probability")[1]
    )
    .persist(StorageLevel.DISK_ONLY)
)

try:

    probe_summary = probe.agg(
        F.count("*").alias("rows"),
        F.min("_probe_score").alias("min_score"),
        F.max("_probe_score").alias("max_score"),
        F.countDistinct(
            "_probe_score"
        ).alias("distinct_scores")
    ).first()

    print("\n=== TRAINING SCORE VARIABILITY ===")
    print(probe_summary.asDict())

    variance_vector = (
        probe.select(
            Summarizer.metrics("variance")
            .summary(F.col("features"))
            .alias("summary")
        )
        .first()["summary"]["variance"]
        .toArray()
    )

    varying = int(
        np.count_nonzero(variance_vector > 1e-12)
    )

    print("\n=== FEATURE VECTOR VARIABILITY ===")

    print("Vector dimension:", len(variance_vector))
    print("Varying components:", varying)
    print(
        "Constant components:",
        len(variance_vector) - varying
    )

    # =================================================
    # 3. CHECK IMPORTANT RETAINED PREDICTORS
    # =================================================

    key_features = [
        "total_investment_value_asof",
        "contribution_active_months_12m",
        "days_since_last_contribution",
        "employer_sg_amount_90d",
        "recent_contribution_count_90d"
    ]

    aggregates = [F.count("*").alias("rows")]

    for c in key_features:

        imputed_name = old_imputed_mapping[c]

        component_index = assembler_inputs.index(
            imputed_name
        )

        aggregates.extend([
            F.avg(F.col(c)).alias(f"{c}_raw_avg"),

            F.avg(
                F.col("_probe_vector")[component_index]
            ).alias(f"{c}_vector_avg")
        ])

    class_stats = (
        probe.groupBy(label_col)
        .agg(*aggregates)
        .orderBy(label_col)
        .collect()
    )

    print("\n=== RETAINED VS CHURNED FEATURE SUMMARY ===")

    for row in class_stats:

        print("\nClass:", row[label_col])
        print("Records:", row["rows"])

        for c in key_features:

            print(
                c,
                "| Raw mean:",
                row[f"{c}_raw_avg"],
                "| Vector mean:",
                row[f"{c}_vector_avg"]
            )

finally:
    probe.unpersist()

print("\nConstant prediction diagnostic completed.")
print("Models trained: 0")
print("Tables modified: 0")
