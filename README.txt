# ============================================================
# CELL 40 - RANDOM FOREST OPTUNA FULL-DATA CANDIDATE
# 3-month prediction horizon
# Full TRAIN and VALIDATION
# TEST and QA excluded
# ============================================================

import time
import math
import mlflow
import mlflow.spark
import pandas as pd

from mlflow.tracking import MlflowClient
from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.ml.feature import Bucketizer

start_time = time.time()

client = MlflowClient()

EXPERIMENT_ID = "1074067138973232"

BASELINE_RUN_ID = "4b71953af1c44fcc99aed96fc3c11624"

STUDY_ID = "rf_optuna_3m_v31_sample25_round01"

RUN_NAME = "mrt_rf_optuna_3m_full_candidate_round01"

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_rf_optuna_label"

WEIGHT_COLUMN = "_rf_optuna_weight"

MIN_PRECISION = 0.60
TARGET_RECALL = 0.70
TARGET_F2 = 0.67

EXPECTED_TRAIN_ROWS = 8298008
EXPECTED_TRAIN_POSITIVES = 211074

EXPECTED_VALIDATION_ROWS = 1750292
EXPECTED_VALIDATION_POSITIVES = 67610

print("=" * 70)
print("RANDOM FOREST FULL-DATA CANDIDATE")
print("=" * 70)


# ============================================================
# 1. Retrieve completed Optuna trials
# ============================================================

runs = client.search_runs(
    experiment_ids=[EXPERIMENT_ID],
    filter_string=(
        f"tags.rf_optuna_study_id = '{STUDY_ID}'"
        " AND tags.trial_complete = 'true'"
        " AND attributes.status = 'FINISHED'"
    ),
    max_results=100
)

assert len(runs) > 0, "No completed Optuna trials found"

eligible_runs = [
    r for r in runs
    if r.data.params.get(
        "precision_constraint_met", ""
    ).lower() == "true"
]

assert eligible_runs, (
    "No Optuna trial met the precision constraint"
)

best_run = max(
    eligible_runs,
    key=lambda r: (
        r.data.metrics["f2"],
        r.data.metrics["recall"],
        r.data.metrics["pr_auc"]
    )
)

p = best_run.data.params

best_params = {
    "num_trees": int(p["num_trees"]),
    "max_depth": int(p["max_depth"]),
    "max_bins": int(p["max_bins"]),
    "min_instances_per_node": int(
        p["min_instances_per_node"]
    ),
    "feature_subset_strategy": p[
        "feature_subset_strategy"
    ],
    "subsampling_rate": float(
        p["subsampling_rate"]
    ),
    "class_weighting": p["class_weighting"]
}

print("\n=== SELECTED OPTUNA CONFIGURATION ===")

print("Completed trials:", len(runs))
print("Selected run:", best_run.info.run_id)

for key, value in best_params.items():
    print(key, ":", value)

print("Sample F2:", best_run.data.metrics["f2"])
print("Sample recall:", best_run.data.metrics["recall"])
print("Sample precision:", best_run.data.metrics["precision"])


# ============================================================
# 2. Retrieve and verify dataset versions
# ============================================================

baseline_run = client.get_run(BASELINE_RUN_ID)
baseline_params = baseline_run.data.params

FEATURE_TABLE = baseline_params["feature_source_table"]

GROUND_TRUTH_TABLE = baseline_params[
    "ground_truth_table"
]

SPLIT_TABLE = baseline_params[
    "temporal_split_table"
]

EXPECTED_VERSIONS = {
    FEATURE_TABLE: 31,
    GROUND_TRUTH_TABLE: 3,
    SPLIT_TABLE: 0
}

def verify_versions():

    for table_name, expected_version in (
        EXPECTED_VERSIONS.items()
    ):

        current_version = int(
            spark.sql(
                f"DESCRIBE HISTORY {table_name} LIMIT 1"
            ).select("version").first()["version"]
        )

        assert current_version == expected_version, (
            f"Unexpected version for {table_name}: "
            f"{current_version}"
        )

        print(
            f"{table_name} | "
            f"Version: {current_version} | PASSED"
        )

print("\n=== DATASET VERSION VERIFICATION ===")

verify_versions()


# ============================================================
# 3. Load original fitted preprocessing pipeline
# ============================================================

original_pipeline = mlflow.spark.load_model(
    f"runs:/{BASELINE_RUN_ID}/pipeline_model"
)

original_rf = original_pipeline.stages[-1]

FEATURE_COLUMN = original_rf.getFeaturesCol()

preprocessor = PipelineModel(
    stages=original_pipeline.stages[:-1]
)

print("\nOriginal feature dimension:",
      original_rf.numFeatures)

assert original_rf.numFeatures == 546


# ============================================================
# 4. Reconstruct original temporal populations
# ============================================================

features = spark.read.table(FEATURE_TABLE)

ground_truth = spark.read.table(GROUND_TRUTH_TABLE)

temporal_split = spark.read.table(SPLIT_TABLE)

split_candidates = [
    "split_name_3m",
    "split_3m",
    "split_assignment_3m",
    "split_name",
    "split",
    "split_assignment",
    "dataset_split",
    "split_type",
    "dataset_split_name",
    "temporal_split",
    "temporal_split_name"
]

horizon_candidates = [
    "horizon_months",
    "prediction_horizon_months",
    "target_horizon_months",
    "prediction_horizon",
    "horizon",
    "target_column"
]

split_column = next(
    (
        c for c in split_candidates
        if c in temporal_split.columns
    ),
    None
)

assert split_column is not None

horizon_column = next(
    (
        c for c in horizon_candidates
        if c in temporal_split.columns
    ),
    None
)

split_assignment = temporal_split

if horizon_column is not None:

    normalized_horizon = F.regexp_replace(
        F.lower(
            F.trim(
                F.col(horizon_column).cast("string")
            )
        ),
        "[ _-]",
        ""
    )

    split_assignment = split_assignment.filter(
        normalized_horizon.isin(
            "3",
            "3.0",
            "3m",
            "3month",
            "3months",
            "targetchurn3m"
        )
    )

split_assignment = (
    split_assignment
    .withColumn(
        "_evaluation_split",
        F.upper(F.trim(F.col(split_column)))
    )
    .filter(
        F.col("_evaluation_split").isin(
            "TRAIN", "VALIDATION"
        )
    )
    .select(
        *KEY_COLUMNS,
        "_evaluation_split"
    )
)

raw_df = (
    features
    .drop(
        TARGET_COLUMN,
        "_split_label",
        "_evaluation_split"
    )
    .join(
        split_assignment,
        KEY_COLUMNS,
        "inner"
    )
    .join(
        ground_truth.select(
            *KEY_COLUMNS,
            F.col(TARGET_COLUMN)
            .cast("double")
            .alias(LABEL_COLUMN)
        ),
        KEY_COLUMNS,
        "inner"
    )
)

train_raw = raw_df.filter(
    F.col("_evaluation_split") == "TRAIN"
)

validation_raw = raw_df.filter(
    F.col("_evaluation_split") == "VALIDATION"
)


# ============================================================
# 5. Prepare full feature vectors
# ============================================================

def prepare_features(df):

    labels = df.select(
        *KEY_COLUMNS,
        LABEL_COLUMN
    )

    transformed = preprocessor.transform(
        df.drop(
            LABEL_COLUMN,
            "_evaluation_split"
        )
    )

    return (
        transformed
        .select(*KEY_COLUMNS, FEATURE_COLUMN)
        .join(labels, KEY_COLUMNS, "inner")
    )


def verify_population(
    df,
    expected_rows,
    expected_positives,
    population_name
):

    stats = df.agg(
        F.count("*").alias("rows"),

        F.countDistinct(
            *KEY_COLUMNS
        ).alias("unique_keys"),

        F.sum(
            F.when(
                F.col(LABEL_COLUMN) == 1.0, 1
            ).otherwise(0)
        ).alias("positives"),

        F.sum(
            F.when(
                F.col(LABEL_COLUMN) == 0.0, 1
            ).otherwise(0)
        ).alias("negatives")

    ).first()

    assert stats["rows"] == expected_rows
    assert stats["unique_keys"] == expected_rows

    assert (
        stats["positives"] == expected_positives
    )

    assert (
        stats["positives"] + stats["negatives"]
        == stats["rows"]
    )

    print(f"\n{population_name} population: PASSED")
    print("Rows:", stats["rows"])
    print("Positive:", stats["positives"])
    print("Negative:", stats["negatives"])

    return stats


train_prepared = None
validation_prepared = None
scores = None
parity_raw = None

try:

    print("\nPreparing full training features...")

    train_prepared = prepare_features(
        train_raw
    ).persist(StorageLevel.DISK_ONLY)

    train_stats = verify_population(
        train_prepared,
        EXPECTED_TRAIN_ROWS,
        EXPECTED_TRAIN_POSITIVES,
        "TRAIN"
    )

    print("\nPreparing full validation features...")

    validation_prepared = prepare_features(
        validation_raw
    ).persist(StorageLevel.DISK_ONLY)

    validation_stats = verify_population(
        validation_prepared,
        EXPECTED_VALIDATION_ROWS,
        EXPECTED_VALIDATION_POSITIVES,
        "VALIDATION"
    )

    assert (
        train_prepared
        .select(FEATURE_COLUMN)
        .first()[0].size == 546
    )


    # ========================================================
    # 6. Calculate class weights using full TRAIN only
    # ========================================================

    positives = train_stats["positives"]
    negatives = train_stats["negatives"]
    total = train_stats["rows"]

    weighting = best_params["class_weighting"]

    if weighting == "unweighted":

        positive_weight = 1.0
        negative_weight = 1.0

    elif weighting == "moderate":

        positive_weight = math.sqrt(
            negatives / positives
        )

        negative_weight = 1.0

    elif weighting == "balanced":

        positive_weight = total / (2 * positives)
        negative_weight = total / (2 * negatives)

    else:

        raise ValueError(
            f"Unexpected class weighting: {weighting}"
        )

    weighted_train = train_prepared.withColumn(
        WEIGHT_COLUMN,

        F.when(
            F.col(LABEL_COLUMN) == 1.0,
            F.lit(positive_weight)
        ).otherwise(
            F.lit(negative_weight)
        )
    )


    # ========================================================
    # 7. Train full Random Forest model
    # ========================================================

    verify_versions()

    with mlflow.start_run(
        experiment_id=EXPERIMENT_ID,
        run_name=RUN_NAME
    ) as active_run:

        full_run_id = active_run.info.run_id

        mlflow.set_tags({
            "model_family": "random_forest",
            "experiment_stage": "optuna_full_candidate",
            "prediction_horizon": "3_month",
            "smoke_test": "false",
            "sample_training": "false",
            "do_not_register_champion": "true",
            "candidate_complete": "false"
        })

        mlflow.log_params({
            **best_params,
            "baseline_run_id": BASELINE_RUN_ID,
            "optuna_parent_run_id": best_run.info.run_id,
            "sample_fraction": 1.0,
            "horizon_months": 3,
            "feature_source_table": FEATURE_TABLE,
            "feature_source_version": 31,
            "ground_truth_table": GROUND_TRUTH_TABLE,
            "ground_truth_table_version": 3,
            "temporal_split_table": SPLIT_TABLE,
            "temporal_split_table_version": 0,
            "class_weight_positive": positive_weight,
            "class_weight_negative": negative_weight,
            "min_precision": MIN_PRECISION,
            "target_recall": TARGET_RECALL,
            "default_model_threshold": 0.5,
            "decision_rule": "positive_score >= selected_threshold",
            "seed": 42
        })

        print("\n=== FULL MODEL TRAINING STARTED ===")

        fit_start = time.time()

        rf = RandomForestClassifier(
            featuresCol=FEATURE_COLUMN,
            labelCol=LABEL_COLUMN,
            weightCol=WEIGHT_COLUMN,
            numTrees=best_params["num_trees"],
            maxDepth=best_params["max_depth"],
            maxBins=best_params["max_bins"],
            minInstancesPerNode=best_params[
                "min_instances_per_node"
            ],
            featureSubsetStrategy=best_params[
                "feature_subset_strategy"
            ],
            subsamplingRate=best_params[
                "subsampling_rate"
            ],
            seed=42
        )

        rf_model = rf.fit(weighted_train)

        fit_minutes = (
            time.time() - fit_start
        ) / 60

        print(
            "Training completed (minutes):",
            round(fit_minutes, 2)
        )

        train_prepared.unpersist()


        # ====================================================
        # 8. Score full validation population once
        # ====================================================

        print("\nScoring full validation population...")

        scores = (
            rf_model.transform(validation_prepared)
            .select(
                LABEL_COLUMN,
                vector_to_array(
                    F.col("probability")
                )[1].alias("score")
            )
            .persist(StorageLevel.DISK_ONLY)
        )

        score_stats = scores.agg(

            F.count("*").alias("rows"),

            F.min("score").alias("min_score"),

            F.max("score").alias("max_score"),

            F.sum(
                F.when(
                    F.col("score").isNull()
                    | F.isnan("score")
                    | (F.col("score") < 0)
                    | (F.col("score") > 1),
                    1
                ).otherwise(0)
            ).alias("invalid_scores")

        ).first()

        assert (
            score_stats["rows"]
            == EXPECTED_VALIDATION_ROWS
        )

        assert score_stats["invalid_scores"] == 0

        print(
            "Score range:",
            score_stats["min_score"],
            score_stats["max_score"]
        )

        validation_prepared.unpersist()


        # ====================================================
        # 9. Calculate ranking metrics
        # ====================================================

        evaluator = BinaryClassificationEvaluator(
            labelCol=LABEL_COLUMN,
            rawPredictionCol="score",
            numBins=1000
        )

        pr_auc = evaluator.evaluate(
            scores,
            {evaluator.metricName: "areaUnderPR"}
        )

        roc_auc = evaluator.evaluate(
            scores,
            {evaluator.metricName: "areaUnderROC"}
        )


        # ====================================================
        # 10. Recall-focused threshold optimization
        # ====================================================

        print("\nOptimizing classification thresholds...")

        thresholds = sorted(
            set(
                [i / 1000 for i in range(0, 101)]
                + [i / 200 for i in range(21, 201)]
                + [
                    float(
                        best_run.data.metrics[
                            "best_threshold"
                        ]
                    )
                ]
                + [0.5]
            )
        )

        bucketizer = Bucketizer(
            splits=[
                float("-inf"),
                *thresholds,
                float("inf")
            ],
            inputCol="score",
            outputCol="_threshold_bucket"
        )

        grouped = (

            bucketizer.transform(scores)

            .groupBy("_threshold_bucket")

            .agg(

                F.sum(
                    F.when(
                        F.col(LABEL_COLUMN) == 1.0,
                        1
                    ).otherwise(0)
                ).alias("positives"),

                F.sum(
                    F.when(
                        F.col(LABEL_COLUMN) == 0.0,
                        1
                    ).otherwise(0)
                ).alias("negatives")

            ).collect()
        )

        bucket_counts = {
            int(r["_threshold_bucket"]): (
                int(r["positives"]),
                int(r["negatives"])
            )
            for r in grouped
        }

        threshold_results = []

        tp = 0
        fp = 0

        val_positives = EXPECTED_VALIDATION_POSITIVES

        val_negatives = (
            EXPECTED_VALIDATION_ROWS - val_positives
        )

        for index in reversed(range(len(thresholds))):

            bucket_id = index + 1

            bucket_tp, bucket_fp = bucket_counts.get(
                bucket_id,
                (0, 0)
            )

            tp += bucket_tp
            fp += bucket_fp

            fn = val_positives - tp
            tn = val_negatives - fp

            predicted_churn = tp + fp

            precision = (
                tp / predicted_churn
                if predicted_churn else 0.0
            )

            recall = tp / val_positives

            f1 = (
                2 * precision * recall
                / (precision + recall)
                if precision + recall else 0.0
            )

            f2 = (
                5 * precision * recall
                / (4 * precision + recall)
                if 4 * precision + recall else 0.0
            )

            threshold_results.append({

                "threshold": thresholds[index],

                "precision": precision,
                "recall": recall,
                "f1": f1,
                "f2": f2,

                "tp": tp,
                "fp": fp,
                "fn": fn,
                "tn": tn,

                "accuracy": (
                    (tp + tn)
                    / EXPECTED_VALIDATION_ROWS
                ),

                "false_negative_rate": (
                    fn / val_positives
                ),

                "predicted_churn": predicted_churn,

                "predicted_churn_pct": (
                    100 * predicted_churn
                    / EXPECTED_VALIDATION_ROWS
                ),

                "precision_constraint_met": (
                    precision >= MIN_PRECISION
                    and predicted_churn > 0
                ),

                "recall_target_met": (
                    recall >= TARGET_RECALL
                )
            })

        threshold_df = pd.DataFrame(
            threshold_results
        )

        eligible = threshold_df[
            threshold_df["precision_constraint_met"]
        ]

        precision_constraint_met = not eligible.empty

        if precision_constraint_met:

            selected = (
                eligible.sort_values(
                    ["f2", "recall", "precision"],
                    ascending=False
                ).iloc[0]
            )

        else:

            print(
                "WARNING: No threshold met "
                "the minimum precision target."
            )

            selected = (
                threshold_df.sort_values(
                    ["f2", "recall", "precision"],
                    ascending=False
                ).iloc[0]
            )

        selected_threshold = float(
            selected["threshold"]
        )


        # ====================================================
        # 11. Log full validation results
        # ====================================================

        final_metrics = {

            "roc_auc": float(roc_auc),
            "pr_auc": float(pr_auc),

            "precision": float(selected["precision"]),
            "recall": float(selected["recall"]),
            "f1": float(selected["f1"]),
            "f2": float(selected["f2"]),
            "accuracy": float(selected["accuracy"]),

            "best_threshold": selected_threshold,

            "confusion_tp": int(selected["tp"]),
            "confusion_fp": int(selected["fp"]),
            "confusion_fn": int(selected["fn"]),
            "confusion_tn": int(selected["tn"]),

            "false_negative_rate": float(
                selected["false_negative_rate"]
            ),

            "predicted_churn_pct": float(
                selected["predicted_churn_pct"]
            ),

            "train_row_count": EXPECTED_TRAIN_ROWS,

            "train_positive_count":
                EXPECTED_TRAIN_POSITIVES,

            "validation_row_count":
                EXPECTED_VALIDATION_ROWS,

            "validation_positive_count":
                EXPECTED_VALIDATION_POSITIVES,

            "final_feature_vector_dimension": 546,

            "fit_minutes": fit_minutes
        }

        mlflow.log_metrics(final_metrics)

        mlflow.log_params({

            "selected_threshold": selected_threshold,

            "precision_constraint_met":
                str(precision_constraint_met).lower(),

            "recall_target_met":
                str(
                    selected["recall"] >= TARGET_RECALL
                ).lower()

        })

        mlflow.log_dict(
            {
                "threshold_results": threshold_results
            },
            "threshold_results.json"
        )


        # ====================================================
        # 12. Save and reload candidate pipeline
        # ====================================================

        print("\nSaving full candidate pipeline...")

        final_pipeline = PipelineModel(
            stages=[
                *preprocessor.stages,
                rf_model
            ]
        )

        model_info = mlflow.spark.log_model(
            final_pipeline,
            artifact_path="rf_optuna_full_pipeline",
            pip_requirements=[
                "pyspark==4.1.0",
                f"mlflow=={mlflow.__version__}"
            ]
        )

        loaded_model = mlflow.spark.load_model(
            model_info.model_uri
        )

        print("Verifying saved model predictions...")

        parity_raw = (

            validation_raw

            .drop(
                LABEL_COLUMN,
                "_evaluation_split"
            )

            .orderBy(*KEY_COLUMNS)

            .limit(32)

            .persist(StorageLevel.DISK_ONLY)
        )

        assert parity_raw.count() == 32

        original_scores = (
            final_pipeline.transform(parity_raw)
            .select(
                *KEY_COLUMNS,
                vector_to_array(
                    F.col("probability")
                )[1].alias("original_score")
            )
        )

        loaded_scores = (
            loaded_model.transform(parity_raw)
            .select(
                *KEY_COLUMNS,
                vector_to_array(
                    F.col("probability")
                )[1].alias("loaded_score")
            )
        )

        parity = (

            original_scores
            .join(
                loaded_scores,
                KEY_COLUMNS,
                "inner"
            )

            .withColumn(
                "score_difference",
                F.abs(
                    F.col("original_score")
                    - F.col("loaded_score")
                )
            )

            .agg(
                F.count("*").alias("rows"),

                F.count(
                    "score_difference"
                ).alias("valid_rows"),

                F.max(
                    "score_difference"
                ).alias("max_difference"),

                F.sum(
                    F.when(
                        F.isnan("score_difference"),
                        1
                    ).otherwise(0)
                ).alias("nan_rows")
            )

            .first()
        )

        assert parity["rows"] == 32
        assert parity["valid_rows"] == 32
        assert parity["nan_rows"] == 0
        assert parity["max_difference"] <= 1e-6

        print("Saved model verification: PASSED")

        verify_versions()

        mlflow.log_param(
            "candidate_model_uri",
            model_info.model_uri
        )

        mlflow.log_metric(
            "total_runtime_minutes",
            (time.time() - start_time) / 60
        )

        mlflow.set_tag(
            "candidate_complete",
            "true"
        )


    # ========================================================
    # 13. Final result
    # ========================================================

    rf_full_candidate_df = pd.DataFrame([{

        "model": "Random Forest Optuna Full",

        "run_id": full_run_id,

        **best_params,
        **final_metrics,

        "model_uri": model_info.model_uri,

        "precision_constraint_met":
            precision_constraint_met,

        "recall_target_met": (
            final_metrics["recall"] >= TARGET_RECALL
        ),

        "f2_target_met": (
            final_metrics["f2"] >= TARGET_F2
        )
    }])

    print("\n" + "=" * 70)

    print("RANDOM FOREST FULL CANDIDATE COMPLETED")

    print("=" * 70)

    print("Run ID:", full_run_id)
    print("Model URI:", model_info.model_uri)

    print("Threshold:", selected_threshold)
    print("Precision:", final_metrics["precision"])
    print("Recall:", final_metrics["recall"])
    print("F2:", final_metrics["f2"])
    print("PR-AUC:", final_metrics["pr_auc"])
    print("ROC-AUC:", final_metrics["roc_auc"])

    print("True positives:", final_metrics["confusion_tp"])
    print("False positives:", final_metrics["confusion_fp"])
    print("False negatives:", final_metrics["confusion_fn"])
    print("True negatives:", final_metrics["confusion_tn"])

    print("Models registered: 0")

    print(
        "Total runtime (minutes):",
        round((time.time() - start_time) / 60, 2)
    )

    print("\n=== FULL CANDIDATE RESULTS ===")

    display(rf_full_candidate_df)

    print("\n=== TOP 15 ELIGIBLE THRESHOLDS ===")

    display(
        threshold_df[
            threshold_df["precision_constraint_met"]
        ].sort_values(
            ["f2", "recall"],
            ascending=False
        ).head(15)
    )

finally:

    for cached_df in [
        train_prepared,
        validation_prepared,
        scores,
        parity_raw
    ]:

        if cached_df is not None:
            cached_df.unpersist()
