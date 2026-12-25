# CELL 63 - CONTROLLED RANDOM FOREST SPLIT DIAGNOSTIC

import time

from pyspark.sql import functions as F
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

diagnostic_label = smoke_rf.getLabelCol()
diagnostic_weight = "_rf_optuna_weight"

# Use only a small portion of the existing TRAIN sample
diagnostic_data = train_smoke.sample(
    False, 0.10, 42
)

# Apply existing fitted preprocessing stages only
for stage in smoke_model.stages[:-1]:
    diagnostic_data = stage.transform(diagnostic_data)

diagnostic_data = (
    diagnostic_data
    .select("features", diagnostic_label)
    .withColumn(diagnostic_weight, F.lit(1.0))
    .persist(StorageLevel.DISK_ONLY)
)

try:

    print("=== DIAGNOSTIC SAMPLE ===")

    print("Training rows:", diagnostic_data.count())

    diagnostic_data.groupBy(
        diagnostic_label
    ).count().show()

    configs = [
        ("A_UNWEIGHTED_SQRT", False, "sqrt"),
        ("B_UNIT_WEIGHT_SQRT", True, "sqrt"),
        ("C_UNIT_WEIGHT_ALL", True, "all")
    ]

    results = []

    for name, use_weight, subset_strategy in configs:

        print("\n" + "=" * 60)
        print("EXPERIMENT:", name)

        params = {
            "featuresCol": "features",
            "labelCol": diagnostic_label,
            "numTrees": 3,
            "maxDepth": 2,
            "maxBins": 64,
            "minInstancesPerNode": 25,
            "featureSubsetStrategy": subset_strategy,
            "subsamplingRate": 0.8,
            "impurity": "gini",
            "minInfoGain": 0.0,
            "bootstrap": True,
            "seed": 42
        }

        if use_weight:
            params["weightCol"] = diagnostic_weight

        diagnostic_rf = RandomForestClassifier(
            **params
        )

        fitted_rf = diagnostic_rf.fit(
            diagnostic_data
        )

        depths = [
            tree.depth for tree in fitted_rf.trees
        ]

        node_counts = [
            tree.numNodes for tree in fitted_rf.trees
        ]

        scored = (
            fitted_rf.transform(diagnostic_data)
            .withColumn(
                "positive_score",
                vector_to_array("probability")[1]
            )
        )

        score_summary = scored.agg(
            F.min("positive_score").alias("min_score"),
            F.max("positive_score").alias("max_score"),
            F.countDistinct("positive_score")
             .alias("distinct_scores")
        ).first().asDict()

        result = {
            "experiment": name,
            "tree_depths": depths,
            "tree_nodes": node_counts,
            "trees_with_splits": sum(
                depth > 0 for depth in depths
            ),
            **score_summary
        }

        results.append(result)

        print(result)

    print("\n=== DIAGNOSTIC COMPARISON ===")

    for result in results:
        print(result)

finally:
    diagnostic_data.unpersist()

print("\n" + "=" * 60)
print("CONTROLLED RF DIAGNOSTIC COMPLETED")
print("Diagnostic models trained:", len(results))
print("Full-volume models trained: 0")
print("Independent TEST accessed: No")
print("Models registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")

print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
