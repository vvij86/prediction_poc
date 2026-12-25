# ============================================================
# CELL 43 - XGBOOST ADVANCED TUNING SMOKE TEST
# 3-month prediction horizon
# 1% TRAIN and VALIDATION sample
# TEST and QA excluded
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

from sklearn.metrics import precision_recall_curve

start_time = time.time()

client = MlflowClient()

PARENT_RUN_ID = "bbd61caa77594b79b520968abadf0b62"

PARENT_MODEL_URI = (
    f"runs:/{PARENT_RUN_ID}/"
    "xgb_optuna_full_candidate"
)

parent_run = client.get_run(PARENT_RUN_ID)

EXPERIMENT_ID = parent_run.info.experiment_id

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_xgb_round2_label"

SAMPLE_FRACTION = 0.01

MIN_PRECISION = 0.60

TARGET_RECALL = 0.70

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
print("XGBOOST ADVANCED TUNING SMOKE TEST")
print("=" * 70)


# ============================================================
# 1. Verify dataset versions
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
            f"Unexpected version: {table_name}"
        )

        print(
            f"{table_name} | Version: {current} | PASSED"
        )


verify_versions()


# ============================================================
# 2. Load previous XGBoost pipeline
# ============================================================

print("\nLoading previous XGBoost pipeline...")

previous_pipeline = mlflow.spark.load_model(
    PARENT_MODEL_URI
)

assert isinstance(
    previous_pipeline,
    PipelineModel
)

previous_xgb = previous_pipeline.stages[-1]

print(
    "Previous estimator:",
    type(previous_xgb).__name__
)

assert (
    "XGBClassifier" in type(previous_xgb).__name__
)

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

assert isinstance(FEATURE_COLUMN, str), (
    "Expected a single vector feature column"
)

assert FEATURE_COLUMN

print("Feature vector column:", FEATURE_COLUMN)

previous_params = {}

for name in [

    "max_depth",
    "n_estimators",
    "learning_rate",
    "min_child_weight",
    "subsample",
    "colsample_bytree",
    "gamma",
    "reg_alpha",
    "reg_lambda",
    "scale_pos_weight",
    "num_workers",
    "tree_method",
    "missing",
    "enable_sparse_data_optim"

]:

    previous_params[name] = get_previous_param(
        [name]
    )

print("\n=== PREVIOUS XGBOOST PARAMETERS ===")

for key, value in previous_params.items():

    print(key, ":", value)

print("\n=== PREVIOUS XGBOOST METRICS ===")

for key, value in sorted(
    parent_run.data.metrics.items()
):

    print(key, ":", value)


# ============================================================
# 3. Reconstruct temporal datasets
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


# ============================================================
# 4. Deterministic 1% sampling
# ============================================================

sample_df = raw_df.filter(

    F.pmod(
        F.xxhash64(*KEY_COLUMNS),
        F.lit(10000)
    ) < int(SAMPLE_FRACTION * 10000)
)

train_raw = sample_df.filter(
    F.col("_evaluation_split") == "TRAIN"
)

validation_raw = sample_df.filter(
    F.col("_evaluation_split") == "VALIDATION"
)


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


def verify_sample(df, name):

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

    assert stats["rows"] == stats["unique_keys"]

    assert stats["positives"] > 0

    assert stats["negatives"] > 0

    assert (
        stats["positives"] + stats["negatives"]
        == stats["rows"]
    )

    print(f"\n{name} sample: PASSED")

    print("Rows:", stats["rows"])

    print("Positives:", stats["positives"])

    print("Negatives:", stats["negatives"])

    return stats


train_prepared = None
validation_prepared = None
scores = None
parity_raw = None

try:

    print("\nPreparing TRAIN sample...")

    train_prepared = prepare_features(

        train_raw

    ).persist(StorageLevel.DISK_ONLY)

    train_stats = verify_sample(
        train_prepared,
        "TRAIN"
    )

    print("\nPreparing VALIDATION sample...")

    validation_prepared = prepare_features(

        validation_raw

    ).persist(StorageLevel.DISK_ONLY)

    validation_stats = verify_sample(
        validation_prepared,
        "VALIDATION"
    )

    feature_dimension = (

        train_prepared

        .select(FEATURE_COLUMN)

        .first()[0].size
    )

    assert (

        validation_prepared

        .select(FEATURE_COLUMN)

        .first()[0].size

        == feature_dimension
    )

    print("Feature dimension:", feature_dimension)


    # ========================================================
    # 5. Advanced smoke configuration
    # ========================================================

    positive_weight = math.sqrt(

        train_stats["negatives"]

        / train_stats["positives"]
    )

    sparse_optimization = bool(

        get_previous_param(
            ["enable_sparse_data_optim"],
            False
        )
    )

    missing_value = float(

        get_previous_param(
            ["missing"],
            float("nan")
        )
    )

    if sparse_optimization:

        assert missing_value == 0.0

    smoke_params = {

        "max_depth": 8,

        "n_estimators": 20,

        "learning_rate": 0.10,

        "min_child_weight": 5,

        "subsample": 0.80,

        "colsample_bytree": 0.80,

        "gamma": 0.10,

        "reg_alpha": 0.10,

        "reg_lambda": 5.0,

        "scale_pos_weight": positive_weight,

        "tree_method": "hist",

        "random_state": SEED
    }

    print("\n=== SMOKE TEST PARAMETERS ===")

    for key, value in smoke_params.items():

        print(key, ":", value)

    estimator = SparkXGBClassifier(

        features_col=FEATURE_COLUMN,

        label_col=LABEL_COLUMN,

        probability_col="probability",

        prediction_col="prediction",

        raw_prediction_col="rawPrediction",

        num_workers=1,

        enable_sparse_data_optim=sparse_optimization,

        missing=missing_value,

        **smoke_params
    )


    # ========================================================
    # 6. Train smoke model
    # ========================================================

    with mlflow.start_run(

        experiment_id=EXPERIMENT_ID,

        run_name="mrt_xgb_round2_3m_smoke"

    ) as active_run:

        smoke_run_id = active_run.info.run_id

        mlflow.set_tags({

            "model_family": "xgboost",

            "experiment_stage": "optuna_round2_smoke",

            "smoke_test": "true",

            "do_not_register_champion": "true",

            "smoke_complete": "false"
        })

        mlflow.log_params({

            **smoke_params,

            "parent_run_id": PARENT_RUN_ID,

            "sample_fraction": SAMPLE_FRACTION,

            "feature_source_version": 31,

            "ground_truth_table_version": 3,

            "temporal_split_table_version": 0,

            "class_weighting": "moderate",

            "num_workers": 1,

            "feature_dimension": feature_dimension,

            "min_precision": MIN_PRECISION,

            "target_recall": TARGET_RECALL
        })

        print("\nXGBoost smoke training started...")

        fit_start = time.time()

        xgb_model = estimator.fit(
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
        # 7. Score validation sample
        # ====================================================

        scores = (

            xgb_model.transform(
                validation_prepared
            )

            .select(

                LABEL_COLUMN,

                vector_to_array(
                    F.col("probability")
                )[1].alias("score")
            )

            .persist(StorageLevel.DISK_ONLY)
        )

        score_rows = scores.limit(30001).collect()

        assert len(score_rows) <= 30000

        assert (
            len(score_rows)
            == validation_stats["rows"]
        )

        # Only labels and scores from the small smoke
        # sample are collected to the Databricks driver.

        y_true = np.array([
            r[LABEL_COLUMN] for r in score_rows
        ])

        y_score = np.array([
            r["score"] for r in score_rows
        ])

        assert np.isfinite(y_score).all()

        assert (
            (y_score >= 0)
            & (y_score <= 1)
        ).all()

        print(
            "Score range:",
            float(y_score.min()),
            float(y_score.max())
        )


        # ====================================================
        # 8. Ranking metrics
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
        # 9. Exact smoke-sample threshold evaluation
        # ====================================================

        precision, recall, thresholds = (

            precision_recall_curve(
                y_true,
                y_score
            )
        )

        precision = precision[:-1]

        recall = recall[:-1]

        denominator = (
            4 * precision + recall
        )

        f2 = np.divide(

            5 * precision * recall,

            denominator,

            out=np.zeros_like(denominator),

            where=denominator > 0
        )

        threshold_df = pd.DataFrame({

            "threshold": thresholds,

            "precision": precision,

            "recall": recall,

            "f2": f2
        })

        eligible = threshold_df[

            threshold_df["precision"]
            >= MIN_PRECISION
        ]

        constraint_met = not eligible.empty

        if constraint_met:

            selected = eligible.sort_values(

                ["f2", "recall", "precision"],

                ascending=False

            ).iloc[0]

        else:

            print(
                "WARNING: No threshold meets "
                "the precision constraint."
            )

            selected = threshold_df.sort_values(

                ["f2", "recall", "precision"],

                ascending=False

            ).iloc[0]

        selected_threshold = float(
            selected["threshold"]
        )

        predictions = (

            y_score >= selected_threshold

        ).astype(int)

        tp = int(np.sum(
            (predictions == 1) & (y_true == 1)
        ))

        fp = int(np.sum(
            (predictions == 1) & (y_true == 0)
        ))

        fn = int(np.sum(
            (predictions == 0) & (y_true == 1)
        ))

        tn = int(np.sum(
            (predictions == 0) & (y_true == 0)
        ))

        assert (
            tp + fp + fn + tn
            == validation_stats["rows"]
        )

        metrics = {

            "pr_auc": float(pr_auc),

            "roc_auc": float(roc_auc),

            "precision": float(
                selected["precision"]
            ),

            "recall": float(
                selected["recall"]
            ),

            "f2": float(selected["f2"]),

            "best_threshold": selected_threshold,

            "confusion_tp": tp,

            "confusion_fp": fp,

            "confusion_fn": fn,

            "confusion_tn": tn,

            "fit_minutes": fit_minutes
        }

        mlflow.log_metrics(metrics)

        mlflow.log_param(

            "precision_constraint_met",

            str(constraint_met).lower()
        )

        mlflow.log_param(

            "decision_rule",

            "positive_score >= selected_threshold"
        )


        # ====================================================
        # 10. Save smoke pipeline
        # ====================================================

        print("\nSaving XGBoost smoke pipeline...")

        combined_pipeline = PipelineModel(

            stages=[
                *preprocessor.stages,
                xgb_model
            ]
        )

        model_info = mlflow.spark.log_model(

            combined_pipeline,

            artifact_path="xgb_round2_smoke_pipeline",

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
        # 11. Verify saved model scoring
        # ====================================================

        parity_raw = (

            validation_raw

            .drop(
                LABEL_COLUMN,
                "_evaluation_split"
            )

            .orderBy(*KEY_COLUMNS)

            .limit(16)

            .persist(StorageLevel.DISK_ONLY)
        )

        assert parity_raw.count() == 16

        original = (

            combined_pipeline.transform(
                parity_raw
            )

            .select(

                *KEY_COLUMNS,

                vector_to_array(
                    F.col("probability")
                )[1].alias("original_score")
            )
        )

        reloaded = (

            loaded_model.transform(
                parity_raw
            )

            .select(

                *KEY_COLUMNS,

                vector_to_array(
                    F.col("probability")
                )[1].alias("reloaded_score")
            )
        )

        parity = (

            original

            .join(
                reloaded,
                KEY_COLUMNS,
                "inner"
            )

            .withColumn(

                "difference",

                F.abs(
                    F.col("original_score")
                    - F.col("reloaded_score")
                )
            )

            .agg(

                F.count("*").alias("rows"),

                F.count(
                    "difference"
                ).alias("valid_rows"),

                F.max(
                    "difference"
                ).alias("max_difference"),

                F.sum(
                    F.when(
                        F.isnan("difference"), 1
                    ).otherwise(0)
                ).alias("nan_rows")
            )

            .first()
        )

        assert parity["rows"] == 16
        assert parity["valid_rows"] == 16
        assert parity["nan_rows"] == 0
        assert parity["max_difference"] <= 1e-6

        print(
            "Saved model verification: PASSED"
        )

        verify_versions()

        mlflow.log_param(

            "candidate_model_uri",

            model_info.model_uri
        )

        mlflow.set_tag(

            "smoke_complete",

            "true"
        )


    # ========================================================
    # 12. Final summary
    # ========================================================

    print("\n" + "=" * 70)

    print("XGBOOST ROUND-2 SMOKE TEST PASSED")

    print("=" * 70)

    print("Run ID:", smoke_run_id)

    print("Model URI:", model_info.model_uri)

    print("Sample fraction:", SAMPLE_FRACTION)

    print(
        "Precision constraint met:",
        constraint_met
    )

    for key, value in metrics.items():

        print(f"{key}: {value}")

    print("Models registered: 0")

    print(

        "Total runtime (minutes):",

        round(
            (time.time() - start_time) / 60,
            2
        )
    )

    display(pd.DataFrame([{

        **smoke_params,

        **metrics,

        "precision_constraint_met": constraint_met,

        "run_id": smoke_run_id,

        "model_uri": model_info.model_uri
    }]))

finally:

    for cached_df in [

        train_prepared,

        validation_prepared,

        scores,

        parity_raw

    ]:

        if cached_df is not None:

            cached_df.unpersist()
