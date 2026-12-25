# CELL 64 - ISOLATED FEATURE LEARNING DIAGNOSTIC

import time

from pyspark.sql import functions as F
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import (
    vector_to_array,
    array_to_vector
)
from pyspark import StorageLevel

start_time = time.time()

diagnostic_label = smoke_rf.getLabelCol()

# Existing fitted assembler
fitted_assembler = smoke_model.stages[-2]

feature_name = "contribution_active_months_12m"

imputed_name = old_imputed_mapping[feature_name]

feature_index = list(
    fitted_assembler.getInputCols()
).index(imputed_name)

print("Selected feature:", feature_name)
print("Vector index:", feature_index)

# ------------------------------------------
# Prepare existing diagnostic sample
# ------------------------------------------

real_data = (
    diagnostic_data
    .select("features", diagnostic_label)
    .withColumn(
        "_active_months",
        vector_to_array("features")[feature_index]
    )
    .withColumn(
        "_has_contribution",
        F.when(
            F.col("_active_months") > 0, 1.0
        ).otherwise(0.0)
    )
    .persist(StorageLevel.DISK_ONLY)
)

def run_learning_check(name, data, label):

    print("\n" + "=" * 60)
    print("EXPERIMENT:", name)

    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol=label,
        numTrees=1,
        maxDepth=2,
        maxBins=64,
        minInstancesPerNode=25,
        featureSubsetStrategy="all",
        subsamplingRate=1.0,
        bootstrap=False,
        minInfoGain=0.0,
        seed=42
    )

    model = rf.fit(data)

    scores = (
        model.transform(data)
        .withColumn(
            "_score",
            vector_to_array("probability")[1]
        )
    )

    summary = scores.agg(
        F.min("_score").alias("min_score"),
        F.max("_score").alias("max_score"),
        F.countDistinct("_score")
         .alias("distinct_scores")
    ).first().asDict()

    depth = model.trees[0].depth

    print("Tree depth:", depth)
    print("Tree nodes:", model.trees[0].numNodes)
    print("Score summary:", summary)

    print(
        "Learning check:",
        "PASSED" if depth > 0 and
        summary["distinct_scores"] > 1
        else "FAILED"
    )

    return {
        "experiment": name,
        "tree_depth": depth,
        **summary
    }


results = []

try:

    print("\n=== REAL FEATURE DISTRIBUTION ===")

    (
        real_data
        .groupBy("_has_contribution")
        .agg(
            F.count("*").alias("population"),
            F.sum(diagnostic_label).alias("churned"),
            (
                F.avg(diagnostic_label) * 100
            ).alias("churn_rate_pct")
        )
        .orderBy("_has_contribution")
        .show(truncate=False)
    )

    # ======================================
    # A - Synthetic data with perfect signal
    # ======================================

    synthetic = (
        spark.range(1000)
        .withColumn(
            "_signal",
            (F.col("id") % 2).cast("double")
        )
        .withColumn(
            "label",
            F.col("_signal")
        )
    )

    synthetic_vector = VectorAssembler(
        inputCols=["_signal"],
        outputCol="features"
    ).transform(synthetic)

    results.append(
        run_learning_check(
            "A_SYNTHETIC_DATA",
            synthetic_vector,
            "label"
        )
    )

    # ======================================
    # B - Single real behavioural feature
    # ======================================

    single_feature = VectorAssembler(
        inputCols=["_has_contribution"],
        outputCol="features"
    ).transform(
        real_data.select(
            "_has_contribution",
            diagnostic_label
        )
    )

    results.append(
        run_learning_check(
            "B_SINGLE_REAL_FEATURE",
            single_feature,
            diagnostic_label
        )
    )

    # ======================================
    # C - Rebuild existing full vector
    # without carrying assembler metadata
    # ======================================

    rebuilt_data = real_data.select(
        diagnostic_label,
        array_to_vector(
            vector_to_array("features")
        ).alias("features")
    )

    results.append(
        run_learning_check(
            "C_REBUILT_FULL_VECTOR",
            rebuilt_data,
            diagnostic_label
        )
    )

    print("\n=== FINAL DIAGNOSTIC COMPARISON ===")

    for result in results:
        print(result)

finally:
    real_data.unpersist()

print("\n" + "=" * 60)
print("ISOLATED LEARNING DIAGNOSTIC COMPLETED")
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
