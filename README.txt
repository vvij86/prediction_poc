# CELL 65 - CLASS IMBALANCE AND SPLIT VERIFICATION

import time

from pyspark.sql import functions as F
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

# Fresh feature and label columns
clean_real = (
    real_data.select(
        F.col("_has_contribution")
         .cast("double").alias("x"),
        F.when(
            F.col(diagnostic_label) == 1.0, 1.0
        ).otherwise(0.0).alias("label")
    )
    .persist(StorageLevel.DISK_ONLY)
)

results = []

try:

    print("=== ACTUAL CLASS DISTRIBUTION ===")

    distribution = (
        clean_real.groupBy("x", "label")
        .count()
        .orderBy("x", "label")
    )

    distribution.show()

    counts = {
        (float(r["x"]), float(r["label"])): r["count"]
        for r in distribution.collect()
    }

    n00 = counts[(0.0, 0.0)]
    n01 = counts[(0.0, 1.0)]
    n10 = counts[(1.0, 0.0)]
    n11 = counts[(1.0, 1.0)]

    negatives = n00 + n10
    positives = n01 + n11
    total = negatives + positives

    positive_weight = negatives / positives

    print("Negative records:", negatives)
    print("Positive records:", positives)
    print("Positive class weight:", positive_weight)

    # Synthetic dataset with exactly the
    # same 2x2 distribution as actual data
    matched_synthetic = (
        spark.range(total)
        .select(
            F.when(
                F.col("id") < n00 + n01, 0.0
            ).otherwise(1.0).alias("x"),

            F.when(
                (
                    (F.col("id") >= n00) &
                    (F.col("id") < n00 + n01)
                ) |
                (F.col("id") >= n00 + n01 + n10),
                1.0
            ).otherwise(0.0).alias("label")
        )
    )

    print("\n=== MATCHED SYNTHETIC DISTRIBUTION ===")

    (
        matched_synthetic
        .groupBy("x", "label")
        .count()
        .orderBy("x", "label")
        .show()
    )

    assembler = VectorAssembler(
        inputCols=["x"],
        outputCol="features"
    )

    synthetic_vector = assembler.transform(
        matched_synthetic
    )

    real_vector = assembler.transform(
        clean_real
    )

    balanced_vector = real_vector.withColumn(
        "_diagnostic_weight",
        F.when(
            F.col("label") == 1.0,
            F.lit(positive_weight)
        ).otherwise(F.lit(1.0))
    )

    experiments = [
        (
            "A_MATCHED_SYNTHETIC_UNWEIGHTED",
            synthetic_vector,
            False
        ),
        (
            "B_CLEAN_REAL_UNWEIGHTED",
            real_vector,
            False
        ),
        (
            "C_CLEAN_REAL_BALANCED",
            balanced_vector,
            True
        )
    ]

    for name, data, weighted in experiments:

        print("\n" + "=" * 60)
        print("EXPERIMENT:", name)

        params = {
            "featuresCol": "features",
            "labelCol": "label",
            "numTrees": 1,
            "maxDepth": 2,
            "maxBins": 64,
            "minInstancesPerNode": 25,
            "featureSubsetStrategy": "all",
            "subsamplingRate": 1.0,
            "bootstrap": False,
            "minInfoGain": 0.0,
            "seed": 42
        }

        if weighted:
            params["weightCol"] = "_diagnostic_weight"

        model = RandomForestClassifier(
            **params
        ).fit(data)

        predictions = (
            model.transform(data)
            .withColumn(
                "_score",
                vector_to_array("probability")[1]
            )
        )

        score_summary = predictions.agg(
            F.min("_score").alias("min_score"),
            F.max("_score").alias("max_score"),
            F.countDistinct("_score")
             .alias("distinct_scores")
        ).first().asDict()

        result = {
            "experiment": name,
            "tree_depth": model.trees[0].depth,
            "tree_nodes": model.trees[0].numNodes,
            **score_summary
        }

        results.append(result)

        print(result)

        print(
            "Learning check:",
            "PASSED"
            if model.trees[0].depth > 0
            and score_summary["distinct_scores"] > 1
            else "FAILED"
        )

    print("\n=== FINAL COMPARISON ===")

    for result in results:
        print(result)

finally:
    clean_real.unpersist()

print("\n" + "=" * 60)
print("CLASS IMBALANCE DIAGNOSTIC COMPLETED")
print("Diagnostic models trained:", len(results))
print("Full-volume models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")
print("Independent TEST accessed: No")
print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
