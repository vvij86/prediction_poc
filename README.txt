# ============================================================
# CELL 45 - XGBOOST OPTUNA ROUND 2 FULL-DATA CANDIDATE
# 3-month prediction horizon
# 100% TRAIN and VALIDATION
# Exact threshold optimization
# No TEST / QA / model registration
# ============================================================

import time
import math
import numpy as np
import pandas as pd
import mlflow
import mlflow.spark
import xgboost
import pyarrow

from mlflow.tracking import MlflowClient
from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from xgboost.spark import SparkXGBClassifier

start_time = time.time()

client = MlflowClient()

PARENT_RUN_ID = "bbd61caa77594b79b520968abadf0b62"

PARENT_MODEL_URI = (
    f"runs:/{PARENT_RUN_ID}/xgb_optuna_full_candidate"
)

EXPERIMENT_ID = client.get_run(
    PARENT_RUN_ID
).info.experiment_id

STUDY_ID = "xgb_round2_3m_v31_sample25"

RUN_NAME = "mrt_xgb_round2_3m_full_candidate"

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_xgb_round2_label"

MIN_PRECISION = 0.60
TARGET_RECALL = 0.70
TARGET_F2 = 0.67
TARGET_PR_AUC = 0.60

EXPECTED_TRAIN_ROWS = 8298008
EXPECTED_TRAIN_POSITIVES = 211074

EXPECTED_VALIDATION_ROWS = 1750292
EXPECTED_VALIDATION_POSITIVES = 67610

SEED = 42

SCHEMA = "mer_wealth_dev.mer_wealth_mra_mlops"

FEATURE_TABLE = (
    f"{SCHEMA}.member_retention_features_v2"
)

GROUND_TRUTH_TABLE = (
    f"{SCHEMA}.member_retention_ground_truth_1m_2m_3m"
)

SPLIT_TABLE = (
    f"{SCHEMA}."
    "member_retention_temporal_split_assignment_1m_2m_3m"
)

EXPECTED_VERSIONS = {
    FEATURE_TABLE: 31,
    GROUND_TRUTH_TABLE: 3,
    SPLIT_TABLE: 0
}

print("=" * 70)
print("XGBOOST ROUND-2 FULL-DATA CANDIDATE")
print("=" * 70)


# ============================================================
# 1. Retrieve best completed Optuna trial
# ============================================================

runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(

        f"tags.xgb_round2_study_id = '{STUDY_ID}'"

        " AND tags.trial_complete = 'true'"

        " AND attributes.status = 'FINISHED'"
    ),

    max_results=100
)

assert runs, "Completed Round-2 trials not found"

eligible_runs = [

    r for r in runs

    if r.data.params.get(

        "precision_constraint_met", ""

    ).lower() == "true"
]

assert eligible_runs, (
    "No feasible Optuna candidate found"
)

best_run = max(

    eligible_runs,

    key=lambda r: (

        r.data.metrics["optuna_objective"],

        r.data.metrics["recall"],

        r.data.metrics["pr_auc"]
    )
)

p = best_run.data.params

best_params = {

    "max_depth": int(p["max_depth"]),

    "n_estimators": int(p["n_estimators"]),

    "learning_rate": float(p["learning_rate"]),

    "min_child_weight": int(p["min_child_weight"]),

    "subsample": float(p["subsample"]),

    "colsample_bytree": float(p["colsample_bytree"]),

    "gamma": float(p["gamma"]),

    "reg_alpha": float(p["reg_alpha"]),

    "reg_lambda": float(p["reg_lambda"])
}

CLASS_WEIGHTING = p["class_weighting"]

NUM_WORKERS = int(p["num_workers"])

print("\nCompleted Optuna trials:", len(runs))

print("Selected trial:", p["study_trial_number"])

print("Selected run:", best_run.info.run_id)

print("\n=== BEST PARAMETERS ===")

for key, value in best_params.items():

    print(key, ":", value)

print("Class weighting:", CLASS_WEIGHTING)
print("Workers:", NUM_WORKERS)


# Prevent accidental duplicate full training

existing_candidates = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(

        f"tags.mlflow.runName = '{RUN_NAME}'"
    ),

    max_results=100
)

assert not any(

    r.info.status in ("RUNNING", "SCHEDULED")

    or (

        r.info.status == "FINISHED"

        and r.data.tags.get("candidate_complete") == "true"
    )

    for r in existing_candidates

), "Full candidate already running or completed"


# ============================================================
# 2. Dataset version verification
# ============================================================

def verify_versions():

    for table_name, expected in (
        EXPECTED_VERSIONS.items()
    ):

        current = int(

            spark.sql(
                f"DESCRIBE HISTORY {table_name} LIMIT 1"
            )

            .select("version")

            .first()["version"]
        )

        assert current == expected, (

            f"Unexpected dataset version: {table_name}"
        )

        print(
            f"{table_name} | Version: {current} | PASSED"
        )


verify_versions()


# ============================================================
# 3. Load previous fitted preprocessing pipeline
# ============================================================

previous_pipeline = mlflow.spark.load_model(
    PARENT_MODEL_URI
)

assert isinstance(
    previous_pipeline,
    PipelineModel
)

previous_xgb = previous_pipeline.stages[-1]

assert "XGBClassifier" in type(previous_xgb).__name__

preprocessor = PipelineModel(
    stages=previous_pipeline.stages[:-1]
)


def get_previous_param(names, default=None):

    for name in names:

        if previous_xgb.hasParam(name):

            param = previous_xgb.getParam(name)

            if previous_xgb.isDefined(param):

                value = previous_xgb.getOrDefault(
                    param
                )

                if value is not None:

                    return value

    return default


FEATURE_COLUMN = get_previous_param(

    ["featuresCol", "features_col"]
)

assert isinstance(FEATURE_COLUMN, str)
assert FEATURE_COLUMN

SPARSE_OPTIMIZATION = bool(

    get_previous_param(

        ["enable_sparse_data_optim"],

        False
    )
)

MISSING_VALUE = float(

    get_previous_param(

        ["missing"],

        float("nan")
    )
)

if SPARSE_OPTIMIZATION:

    assert MISSING_VALUE == 0.0

print("\nFeature column:", FEATURE_COLUMN)

print("Sparse optimization:", SPARSE_OPTIMIZATION)


# ============================================================
# 4. Reconstruct full temporal datasets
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

        F.upper(
            F.trim(F.col(split_column))
        )
    )

    .filter(

        F.col("_evaluation_split").isin(

            "TRAIN",

            "VALIDATION"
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

        "_evaluation_split",

        "_split_label"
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
# 5. Data preparation and population verification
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

        .select(

            *KEY_COLUMNS,

            FEATURE_COLUMN
        )

        .join(

            labels,

            KEY_COLUMNS,

            "inner"
        )
    )


def verify_population(
    df,
    name,
    expected_rows,
    expected_positives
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

    assert stats["positives"] == expected_positives

    assert (

        stats["positives"] + stats["negatives"]

        == expected_rows
    )

    print(f"\n{name} POPULATION VERIFIED")

    print("Rows:", stats["rows"])
    print("Positives:", stats["positives"])
    print("Negatives:", stats["negatives"])

    return stats


train_prepared = None
validation_prepared = None
scores = None
parity_raw = None

try:

    print("\nPreparing full TRAIN dataset...")

    train_prepared = prepare_features(

        train_raw

    ).persist(StorageLevel.DISK_ONLY)

    train_stats = verify_population(

        train_prepared,

        "TRAIN",

        EXPECTED_TRAIN_ROWS,

        EXPECTED_TRAIN_POSITIVES
    )

    print("\nPreparing full VALIDATION dataset...")

    validation_prepared = prepare_features(

        validation_raw

    ).persist(StorageLevel.DISK_ONLY)

    validation_stats = verify_population(

        validation_prepared,

        "VALIDATION",

        EXPECTED_VALIDATION_ROWS,

        EXPECTED_VALIDATION_POSITIVES
    )

    feature_dimension = (

        train_prepared

        .select(FEATURE_COLUMN)

        .first()[0].size
    )

    assert feature_dimension == int(
        p["feature_dimension"]
    )

    assert (

        validation_prepared

        .select(FEATURE_COLUMN)

        .first()[0].size

        == feature_dimension
    )

    print("Feature dimension:", feature_dimension)


    # ========================================================
    # 6. Recalculate class weight using full TRAIN
    # ========================================================

    ratio = (

        train_stats["negatives"]

        / train_stats["positives"]
    )

    class_weights = {

        "unweighted": 1.0,

        "light": ratio ** 0.25,

        "moderate": math.sqrt(ratio),

        "balanced": ratio
    }

    positive_weight = class_weights[
        CLASS_WEIGHTING
    ]

    print(
        "Full training positive weight:",
        positive_weight
    )

    verify_versions()


    # ========================================================
    # 7. Full XGBoost training
    # ========================================================

    with mlflow.start_run(

        experiment_id=EXPERIMENT_ID,

        run_name=RUN_NAME

    ) as active_run:

        full_run_id = active_run.info.run_id

        mlflow.set_tags({

            "model_family": "xgboost",

            "experiment_stage":
                "optuna_round2_full_candidate",

            "candidate_complete": "false",

            "sample_training": "false",

            "smoke_test": "false",

            "do_not_register_champion": "true"
        })

        mlflow.log_params({

            **best_params,

            "class_weighting": CLASS_WEIGHTING,

            "scale_pos_weight": positive_weight,

            "parent_run_id": PARENT_RUN_ID,

            "optuna_parent_run_id": best_run.info.run_id,

            "sample_fraction": 1.0,

            "feature_source_table": FEATURE_TABLE,

            "feature_source_version": 31,

            "ground_truth_table": GROUND_TRUTH_TABLE,

            "ground_truth_table_version": 3,

            "temporal_split_table": SPLIT_TABLE,

            "temporal_split_table_version": 0,

            "feature_dimension": feature_dimension,

            "num_workers": NUM_WORKERS,

            "tree_method": "hist",

            "random_state": SEED,

            "min_precision": MIN_PRECISION,

            "target_recall": TARGET_RECALL,

            "decision_rule":
                "positive_score >= selected_threshold"
        })

        estimator = SparkXGBClassifier(

            features_col=FEATURE_COLUMN,

            label_col=LABEL_COLUMN,

            probability_col="probability",

            prediction_col="prediction",

            raw_prediction_col="rawPrediction",

            num_workers=NUM_WORKERS,

            enable_sparse_data_optim=SPARSE_OPTIMIZATION,

            missing=MISSING_VALUE,

            scale_pos_weight=positive_weight,

            tree_method="hist",

            random_state=SEED,

            **best_params
        )

        print("\n=== FULL XGBOOST TRAINING STARTED ===")

        fit_start = time.time()

        full_model = estimator.fit(
            train_prepared
        )

        fit_minutes = (

            time.time() - fit_start

        ) / 60

        print(
            "Fit runtime (minutes):",
            round(fit_minutes, 2)
        )

        train_prepared.unpersist()


        # ====================================================
        # 8. Score full validation dataset
        # ====================================================

        print("\nScoring full validation dataset...")

        scores = (

            full_model.transform(
                validation_prepared
            )

            .select(

                LABEL_COLUMN,

                vector_to_array(

                    F.col("probability")

                )[1]

                .cast("double")

                .alias("score")
            )

            .persist(StorageLevel.DISK_ONLY)
        )

        # Collect only target labels and scalar scores.
        # No identifiers or feature vectors collected.

        score_pdf = (

            scores

            .limit(EXPECTED_VALIDATION_ROWS + 1)

            .toPandas()
        )

        assert (

            len(score_pdf)

            == EXPECTED_VALIDATION_ROWS
        )

        y_true = score_pdf[
            LABEL_COLUMN
        ].to_numpy()

        y_score = score_pdf[
            "score"
        ].to_numpy()

        assert np.isfinite(y_score).all()

        assert (

            (y_score >= 0)

            & (y_score <= 1)

        ).all()

        assert np.isin(y_true, [0, 1]).all()

        assert (

            int(y_true.sum())

            == EXPECTED_VALIDATION_POSITIVES
        )

        print(

            "Score range:",

            float(y_score.min()),

            float(y_score.max())
        )

        validation_prepared.unpersist()


        # ====================================================
        # 9. Ranking metrics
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

        scores.unpersist()


        # ====================================================
        # 10. Exact threshold optimization
        # Evaluate every distinct score threshold
        # ====================================================

        print("\nEvaluating exact classification thresholds...")

        order = np.argsort(

            -y_score,

            kind="stable"
        )

        sorted_scores = y_score[order]

        sorted_labels = y_true[order].astype(
            np.int64
        )

        # End position of each distinct score group.
        # Equal scores remain together.

        ends = np.r_[

            np.flatnonzero(

                sorted_scores[:-1]

                != sorted_scores[1:]
            ),

            len(sorted_scores) - 1
        ]

        thresholds = sorted_scores[ends]

        predicted_count = ends + 1

        tp = np.cumsum(sorted_labels)[ends]

        fp = predicted_count - tp

        fn = EXPECTED_VALIDATION_POSITIVES - tp

        tn = (

            EXPECTED_VALIDATION_ROWS

            - EXPECTED_VALIDATION_POSITIVES

            - fp
        )

        precision = tp / predicted_count

        recall = tp / EXPECTED_VALIDATION_POSITIVES

        f1 = np.divide(

            2 * precision * recall,

            precision + recall,

            out=np.zeros_like(precision),

            where=(precision + recall) > 0
        )

        f2 = np.divide(

            5 * precision * recall,

            4 * precision + recall,

            out=np.zeros_like(precision),

            where=(4 * precision + recall) > 0
        )

        predicted_pct = (

            100 * predicted_count

            / EXPECTED_VALIDATION_ROWS
        )

        print(

            "Distinct non-empty threshold configurations:",

            len(thresholds)
        )


        def choose_index(indices, ranking):

            if len(indices) == 0:

                return None

            if ranking == "f2":

                order = np.lexsort((

                    precision[indices],

                    recall[indices],

                    f2[indices]
                ))

            elif ranking == "recall":

                order = np.lexsort((

                    precision[indices],

                    f2[indices],

                    recall[indices]
                ))

            else:

                order = np.lexsort((

                    recall[indices],

                    f2[indices],

                    precision[indices]
                ))

            return int(indices[order[-1]])


        def result_at(i):

            if i is None:

                return {"constraint_met": False}

            return {

                "constraint_met": True,

                "threshold": float(thresholds[i]),

                "precision": float(precision[i]),

                "recall": float(recall[i]),

                "f1": float(f1[i]),

                "f2": float(f2[i]),

                "tp": int(tp[i]),

                "fp": int(fp[i]),

                "fn": int(fn[i]),

                "tn": int(tn[i]),

                "accuracy": float(

                    (tp[i] + tn[i])

                    / EXPECTED_VALIDATION_ROWS
                ),

                "false_negative_rate": float(

                    fn[i]

                    / EXPECTED_VALIDATION_POSITIVES
                ),

                "predicted_churn": int(

                    predicted_count[i]
                ),

                "predicted_churn_pct": float(

                    predicted_pct[i]
                )
            }


        eligible = np.flatnonzero(

            precision >= MIN_PRECISION
        )

        precision_constraint_met = len(eligible) > 0

        if precision_constraint_met:

            best_index = choose_index(

                eligible,

                "f2"
            )

        else:

            print(
                "WARNING: Precision target not met."
            )

            best_index = int(

                np.argmax(f2)
            )

        selected = result_at(best_index)

        selected["constraint_met"] = (

            precision_constraint_met
        )


        # ====================================================
        # 11. Save recall-focused and capacity scenarios
        # ====================================================

        precision_scenarios = []

        for floor in [

            0.99, 0.95, 0.90, 0.80,

            0.70, 0.60, 0.50, 0.40,

            0.30, 0.20, 0.10
        ]:

            indices = np.flatnonzero(

                precision >= floor
            )

            i = choose_index(

                indices,

                "recall"
            )

            precision_scenarios.append({

                "minimum_precision": floor,

                **result_at(i)
            })

        recall_scenarios = []

        for target in [

            0.50, 0.60, 0.70,

            0.80, 0.90, 0.95
        ]:

            indices = np.flatnonzero(

                recall >= target
            )

            i = choose_index(

                indices,

                "precision"
            )

            recall_scenarios.append({

                "target_recall": target,

                **result_at(i)
            })

        capacity_scenarios = []

        for capacity in [

            1, 2, 3, 5, 10, 15, 20
        ]:

            indices = np.flatnonzero(

                predicted_pct <= capacity
            )

            i = choose_index(

                indices,

                "recall"
            )

            capacity_scenarios.append({

                "campaign_capacity_pct": capacity,

                **result_at(i)
            })

        benchmark_indices = np.flatnonzero(

            (precision >= MIN_PRECISION)

            & (recall >= TARGET_RECALL)

            & (f2 >= TARGET_F2)
        )

        benchmark_met = (

            len(benchmark_indices) > 0

            and pr_auc >= TARGET_PR_AUC
        )

        max_recall_at_precision60 = (

            float(np.max(recall[eligible]))

            if precision_constraint_met else 0.0
        )


        # ====================================================
        # 12. Log full candidate metrics
        # ====================================================

        final_metrics = {

            "pr_auc": float(pr_auc),

            "roc_auc": float(roc_auc),

            "precision": selected["precision"],

            "recall": selected["recall"],

            "f1": selected["f1"],

            "f2": selected["f2"],

            "accuracy": selected["accuracy"],

            "best_threshold": selected["threshold"],

            "confusion_tp": selected["tp"],

            "confusion_fp": selected["fp"],

            "confusion_fn": selected["fn"],

            "confusion_tn": selected["tn"],

            "false_negative_rate":

                selected["false_negative_rate"],

            "predicted_churn_pct":

                selected["predicted_churn_pct"],

            "max_recall_at_precision60":

                max_recall_at_precision60,

            "train_row_count": EXPECTED_TRAIN_ROWS,

            "train_positive_count":

                EXPECTED_TRAIN_POSITIVES,

            "validation_row_count":

                EXPECTED_VALIDATION_ROWS,

            "validation_positive_count":

                EXPECTED_VALIDATION_POSITIVES,

            "final_feature_vector_dimension":

                feature_dimension,

            "fit_minutes": fit_minutes
        }

        mlflow.log_metrics(final_metrics)

        mlflow.log_params({

            "selected_threshold":

                selected["threshold"],

            "precision_constraint_met":

                str(precision_constraint_met).lower(),

            "benchmark_met":

                str(benchmark_met).lower(),

            "threshold_configurations":

                len(thresholds)
        })

        mlflow.log_dict(

            {

                "selected_configuration": selected,

                "precision_floor_scenarios":

                    precision_scenarios,

                "recall_target_scenarios":

                    recall_scenarios,

                "campaign_capacity_scenarios":

                    capacity_scenarios,

                "benchmark_met": bool(benchmark_met)
            },

            "threshold_scenarios.json"
        )


        # ====================================================
        # 13. Save full model pipeline
        # ====================================================

        print("\nSaving full XGBoost candidate...")

        final_pipeline = PipelineModel(

            stages=[

                *preprocessor.stages,

                full_model
            ]
        )

        model_info = mlflow.spark.log_model(

            final_pipeline,

            artifact_path="xgb_round2_full_pipeline",

            pip_requirements=[

                "pyspark==4.1.0",

                f"mlflow=={mlflow.__version__}",

                f"xgboost=={xgboost.__version__}",

                f"numpy=={np.__version__}",

                f"pandas=={pd.__version__}",

                f"pyarrow=={pyarrow.__version__}"
            ]
        )

        loaded_model = mlflow.spark.load_model(

            model_info.model_uri
        )


        # ====================================================
        # 14. Verify saved model scoring parity
        # ====================================================

        print("\nVerifying saved model predictions...")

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

                "difference",

                F.abs(

                    F.col("original_score")

                    - F.col("loaded_score")
                )
            )

            .agg(

                F.count("*").alias("rows"),

                F.count("difference").alias("valid_rows"),

                F.max("difference").alias("max_difference"),

                F.sum(

                    F.when(

                        F.isnan("difference"),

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
    # 15. Final output
    # ========================================================

    xgb_round2_full_candidate_df = pd.DataFrame([{

        "model": "XGBoost Round-2 Full",

        "run_id": full_run_id,

        **best_params,

        "class_weighting": CLASS_WEIGHTING,

        "scale_pos_weight": positive_weight,

        **final_metrics,

        "precision_constraint_met":

            precision_constraint_met,

        "benchmark_met": benchmark_met,

        "model_uri": model_info.model_uri
    }])

    print("\n" + "=" * 70)

    print("XGBOOST ROUND-2 FULL CANDIDATE COMPLETED")

    print("=" * 70)

    print("Run ID:", full_run_id)

    print("Model URI:", model_info.model_uri)

    print("\n=== FINAL METRICS ===")

    for key, value in final_metrics.items():

        print(key, ":", value)

    print("\nBenchmark achieved:", benchmark_met)

    print("Models registered: 0")

    print(

        "Total runtime (minutes):",

        round((time.time() - start_time) / 60, 2)
    )

    print("\n=== FULL CANDIDATE RESULTS ===")

    display(xgb_round2_full_candidate_df)

    print("\n=== MAXIMUM RECALL BY PRECISION FLOOR ===")

    display(
        pd.DataFrame(precision_scenarios)
    )

    print("\n=== MAXIMUM PRECISION BY RECALL TARGET ===")

    display(
        pd.DataFrame(recall_scenarios)
    )

    print("\n=== CAMPAIGN CAPACITY SCENARIOS ===")

    display(
        pd.DataFrame(capacity_scenarios)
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
