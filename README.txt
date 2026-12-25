# CELL 68 - EXTENDED RF EXPERIMENT
# TRAIN + VALIDATION ONLY

import time
import numpy as np
import pandas as pd

from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

# ==========================================
# 1. CONFIGURATION
# ==========================================

TIME_BUDGET_MIN = 100

TRAIN_FRACTION = 0.25
VALIDATION_FRACTION = 0.10

SEED = 42
NUM_TREES = 40
MAX_DEPTH = 8

MIN_PRECISION = 0.60
TARGET_RECALL = 0.70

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

KEYS = ["account_id", "as_of_date"]

LABEL = "_rf_optuna_label"
WEIGHT = "_overnight_weight"

EXCLUDED_PROFILE = [
    "database_code",
    "member_source",
    "benefit_class"
]

overnight_results = []

raw_data = None
vector_data = None
sample_keys = None

def elapsed_minutes():

    return (time.time() - start_time) / 60

print("=== EXTENDED RF EXPERIMENT CONFIG ===")

print("Training fraction:", TRAIN_FRACTION)
print("Validation fraction:", VALIDATION_FRACTION)
print("Feature version:", FEATURE_VERSION)
print("Ground truth version:", GROUND_TRUTH_VERSION)
print("Split version:", SPLIT_VERSION)
print("Time budget:", TIME_BUDGET_MIN)
print("Excluded profile features:", EXCLUDED_PROFILE)

try:

    # ======================================
    # 2. LOAD PINNED DATA VERSIONS
    # ======================================

    source_features = (
        spark.read
        .option("versionAsOf", FEATURE_VERSION)
        .table(FEATURE_TABLE)
    )

    source_truth = (
        spark.read
        .option("versionAsOf", GROUND_TRUTH_VERSION)
        .table(GROUND_TRUTH_TABLE)
    )

    source_splits = (
        spark.read
        .option("versionAsOf", SPLIT_VERSION)
        .table(SPLIT_TABLE)
    )

    if "horizon_months" in source_splits.columns:

        source_splits = source_splits.filter(
            F.col("horizon_months") == 3
        )

    if "horizon_months" in source_truth.columns:

        source_truth = source_truth.filter(
            F.col("horizon_months") == 3
        )

    assert "target_churn_3m" in source_truth.columns, \
        "Ground truth label column requires review"

    # ======================================
    # 3. VERIFY TEMPORAL POPULATION
    # ======================================

    eligible_splits = (
        source_splits
        .filter(
            F.col("split_type").isin(
                "TRAIN", "VALIDATION"
            )
        )
        .select(*KEYS, "split_type")
    )

    original_population = {
        r["split_type"]: r["count"]
        for r in eligible_splits
        .groupBy("split_type")
        .count()
        .collect()
    }

    print("\n=== ORIGINAL POPULATION ===")

    print(original_population)

    assert original_population["TRAIN"] == 8298008
    assert original_population["VALIDATION"] == 1750292

    # ======================================
    # 4. CREATE LARGER FIXED SAMPLE
    # ======================================

    sample_keys = (
        eligible_splits.sampleBy(
            "split_type",
            fractions={
                "TRAIN": TRAIN_FRACTION,
                "VALIDATION": VALIDATION_FRACTION
            },
            seed=SEED
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    sample_population = {
        r["split_type"]: r["count"]
        for r in sample_keys
        .groupBy("split_type")
        .count()
        .collect()
    }

    sample_count = sum(sample_population.values())

    unique_keys = sample_keys.select(
        *KEYS
    ).distinct().count()

    assert unique_keys == sample_count, \
        "Duplicate sample keys detected"

    print("\n=== SAMPLE POPULATION ===")

    print(sample_population)

    # ======================================
    # 5. BUILD RAW MODEL DATA
    # ======================================

    numerical_inputs = list(
        original_imputer.getInputCols()
    )

    categorical_inputs = list(
        original_indexer.getInputCols()
    )

    all_raw_inputs = (
        numerical_inputs + categorical_inputs
    )

    assert len(all_raw_inputs) == 82

    missing_columns = [
        c for c in all_raw_inputs
        if c not in source_features.columns
    ]

    assert not missing_columns, missing_columns

    feature_input = (
        source_features
        .select(*KEYS, *all_raw_inputs)
        .withColumn("_feature_matched", F.lit(1))
    )

    truth_input = source_truth.select(
        *KEYS,
        F.col("target_churn_3m")
         .cast("double")
         .alias(LABEL)
    )

    raw_data = (
        sample_keys
        .join(feature_input, KEYS, "left")
        .join(truth_input, KEYS, "left")
        .persist(StorageLevel.DISK_ONLY)
    )

    verification = (
        raw_data
        .groupBy("split_type")
        .agg(
            F.count("*").alias("rows"),

            F.sum(
                F.when(
                    F.col("_feature_matched")
                     .isNull(), 1
                ).otherwise(0)
            ).alias("unmatched"),

            F.sum(
                F.when(
                    F.col(LABEL).isNull() |
                    (~F.col(LABEL).isin(0.0, 1.0)),
                    1
                ).otherwise(0)
            ).alias("invalid_labels"),

            F.sum(LABEL).alias("positives")
        )
        .collect()
    )

    print("\n=== SAMPLE VERIFICATION ===")

    for r in verification:

        print(r.asDict())

        assert r["unmatched"] == 0
        assert r["invalid_labels"] == 0

        assert (
            r["rows"]
            == sample_population[r["split_type"]]
        )

    population_stats = {
        r["split_type"]: r.asDict()
        for r in verification
    }

    train_positive = (
        population_stats["TRAIN"]["positives"]
    )

    train_negative = (
        population_stats["TRAIN"]["rows"]
        - train_positive
    )

    balanced_weight = train_negative / train_positive

    print("Balanced positive weight:", balanced_weight)

    # ======================================
    # 6. FIT PREPROCESSING ON TRAIN ONLY
    # ======================================

    print("\n=== PREPROCESSING STARTED ===")

    extended_preprocessor = (
        full_preprocessor.fit(
            raw_data.filter(
                F.col("split_type") == "TRAIN"
            )
        )
    )

    # Map raw categorical columns to their
    # encoded vector output names

    index_mapping = dict(zip(
        original_indexer.getInputCols(),
        original_indexer.getOutputCols()
    ))

    encoder_mapping = dict(zip(
        original_encoder.getInputCols(),
        original_encoder.getOutputCols()
    ))

    excluded_encoded = [
        encoder_mapping[index_mapping[c]]
        for c in EXCLUDED_PROFILE
    ]

    print("Excluded encoded columns:", excluded_encoded)

    selective_inputs = [
        c
        for c in original_assembler.getInputCols()
        if c not in excluded_encoded
    ]

    assert (
        len(original_assembler.getInputCols())
        - len(selective_inputs)
    ) == 3

    selective_assembler = VectorAssembler(
        inputCols=selective_inputs,
        outputCol="selective_features",
        handleInvalid=original_assembler.getHandleInvalid()
    )

    vector_data = (
        selective_assembler.transform(
            extended_preprocessor.transform(raw_data)
        )
        .select(
            "split_type",
            LABEL,
            "features",
            "selective_features"
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    vector_count = vector_data.count()

    assert vector_count == sample_count

    dimensions = vector_data.select(
        "features",
        "selective_features"
    ).first()

    print(
        "82-feature vector dimension:",
        dimensions["features"].size
    )

    print(
        "79-feature vector dimension:",
        dimensions["selective_features"].size
    )

    # Release raw data cache
    raw_data.unpersist()
    sample_keys.unpersist()

    # ======================================
    # 7. CONFIGURE SIX CANDIDATES
    # ======================================

    experiments = [
        ("A_82_BALANCED", "features", 82, balanced_weight),
        ("B_79_BALANCED", "selective_features", 79,
         balanced_weight),

        ("C_82_WEIGHT_8", "features", 82, 8.0),
        ("D_79_WEIGHT_8", "selective_features", 79, 8.0),

        ("E_82_UNWEIGHTED", "features", 82, 1.0),
        ("F_79_UNWEIGHTED", "selective_features", 79, 1.0)
    ]

    # ======================================
    # 8. TRAIN AND EVALUATE SEQUENTIALLY
    # ======================================

    for name, vector_col, raw_count, pos_weight in experiments:

        if elapsed_minutes() >= TIME_BUDGET_MIN:

            print("\nTime budget reached.")
            print("No additional candidates will start.")
            break

        model_start = time.time()
        scores = None

        print("\n" + "=" * 70)
        print("STARTING MODEL:", name)
        print("Positive class weight:", pos_weight)

        try:

            candidate_train = (
                vector_data
                .filter(F.col("split_type") == "TRAIN")
                .select(vector_col, LABEL)
                .withColumn(
                    WEIGHT,
                    F.when(
                        F.col(LABEL) == 1.0,
                        F.lit(float(pos_weight))
                    ).otherwise(F.lit(1.0))
                )
            )

            candidate_validation = (
                vector_data
                .filter(
                    F.col("split_type") == "VALIDATION"
                )
                .select(vector_col, LABEL)
            )

            estimator = RandomForestClassifier(
                featuresCol=vector_col,
                labelCol=LABEL,
                weightCol=WEIGHT,
                numTrees=NUM_TREES,
                maxDepth=MAX_DEPTH,
                maxBins=64,
                minInstancesPerNode=25,
                featureSubsetStrategy="sqrt",
                subsamplingRate=0.8,
                impurity="gini",
                minInfoGain=0.0,
                bootstrap=True,
                maxMemoryInMB=256,
                seed=SEED
            )

            candidate_model = estimator.fit(
                candidate_train
            )

            trees_with_splits = sum(
                t.depth > 0
                for t in candidate_model.trees
            )

            print(
                "Trees with splits:",
                trees_with_splits,
                "/",
                NUM_TREES
            )

            scores = (
                candidate_model
                .transform(candidate_validation)
                .withColumn(
                    "score",
                    vector_to_array("probability")[1]
                )
                .select(LABEL, "score")
                .persist(StorageLevel.DISK_ONLY)
            )

            roc = BinaryClassificationEvaluator(
                labelCol=LABEL,
                rawPredictionCol="score",
                metricName="areaUnderROC"
            ).evaluate(scores)

            pr = BinaryClassificationEvaluator(
                labelCol=LABEL,
                rawPredictionCol="score",
                metricName="areaUnderPR"
            ).evaluate(scores)

            # Exact threshold comparison
            # on the VALIDATION sample only

            thresholds = (
                scores.groupBy("score")
                .agg(
                    F.count("*").alias("records"),
                    F.sum(LABEL).alias("positives")
                )
                .toPandas()
                .sort_values(
                    "score",
                    ascending=False
                )
            )

            total_positive = (
                thresholds["positives"].sum()
            )

            thresholds["tp"] = (
                thresholds["positives"].cumsum()
            )

            thresholds["predicted_positive"] = (
                thresholds["records"].cumsum()
            )

            thresholds["fp"] = (
                thresholds["predicted_positive"]
                - thresholds["tp"]
            )

            thresholds["fn"] = (
                total_positive - thresholds["tp"]
            )

            thresholds["precision"] = (
                thresholds["tp"]
                / thresholds["predicted_positive"]
            )

            thresholds["recall"] = (
                thresholds["tp"] / total_positive
            )

            thresholds["f2"] = (
                5 * thresholds["tp"]
                / (
                    5 * thresholds["tp"]
                    + 4 * thresholds["fn"]
                    + thresholds["fp"]
                )
            )

            best_f2 = thresholds.sort_values(
                "f2",
                ascending=False
            ).iloc[0]

            p60 = thresholds[
                thresholds["precision"] >= MIN_PRECISION
            ]

            r70 = thresholds[
                thresholds["recall"] >= TARGET_RECALL
            ]

            max_recall_at_p60 = (
                float(p60["recall"].max())
                if not p60.empty else None
            )

            max_precision_at_r70 = (
                float(r70["precision"].max())
                if not r70.empty else None
            )

            result = {
                "model": name,
                "raw_features": raw_count,
                "positive_weight": float(pos_weight),

                "trees_with_splits": trees_with_splits,
                "distinct_scores": len(thresholds),

                "roc_auc": float(roc),
                "pr_auc": float(pr),

                "best_f2": float(best_f2["f2"]),
                "precision_at_best_f2": float(
                    best_f2["precision"]
                ),
                "recall_at_best_f2": float(
                    best_f2["recall"]
                ),

                "max_recall_at_precision_60": (
                    max_recall_at_p60
                ),

                "max_precision_at_recall_70": (
                    max_precision_at_r70
                ),

                "both_targets_met": bool(
                    max_recall_at_p60 is not None
                    and max_recall_at_p60 >= TARGET_RECALL
                ),

                "runtime_minutes": round(
                    (time.time() - model_start) / 60, 2
                )
            }

            overnight_results.append(result)

            print("\n=== CANDIDATE COMPLETED ===")

            for key, value in result.items():
                print(f"{key}: {value}")

            print("\n=== COMPARISON SO FAR ===")

            print(
                pd.DataFrame(overnight_results)
                .to_string(index=False)
            )

            print(
                "Total elapsed minutes:",
                round(elapsed_minutes(), 2)
            )

        except Exception as exc:

            print("CANDIDATE FAILED:", name)
            print(str(exc))

            print(
                "Stopping further experiments "
                "to avoid repeated resource failures."
            )

            break

        finally:

            if scores is not None:
                scores.unpersist()

    # ======================================
    # 9. FINAL COMPARISON
    # ======================================

    print("\n" + "=" * 70)
    print("EXTENDED EXPERIMENT FINAL COMPARISON")

    if overnight_results:

        overnight_comparison = pd.DataFrame(
            overnight_results
        ).sort_values(
            ["both_targets_met", "best_f2", "pr_auc"],
            ascending=False
        )

        display(overnight_comparison)

        print("\n=== FINAL COMPARISON TEXT ===")
        print(
            overnight_comparison.to_string(index=False)
        )

    else:

        print("No candidate completed successfully.")

finally:

    if raw_data is not None:
        raw_data.unpersist()

    if vector_data is not None:
        vector_data.unpersist()

    if sample_keys is not None:
        sample_keys.unpersist()

print("\n" + "=" * 70)
print("EXTENDED RF EXPERIMENT FINISHED")
print("Candidates completed:", len(overnight_results))
print("Full-volume models trained: 0")
print("Models explicitly registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")
print("Independent TEST evaluated: No")
print("Total runtime minutes:", round(elapsed_minutes(), 2))
