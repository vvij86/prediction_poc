# ============================================================
# CELL 44 - XGBOOST OPTUNA ROUND 2
# 3-month prediction horizon
# 25% TRAIN and VALIDATION
# Maximum 12 trials / 7200-second Optuna budget
# Restart-safe completed-trial recovery
# TEST and QA excluded
# ============================================================

import time
import math
import numpy as np
import pandas as pd
import optuna
import mlflow
import mlflow.spark

from mlflow.tracking import MlflowClient

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator

from xgboost.spark import SparkXGBClassifier

from sklearn.metrics import precision_recall_curve

from optuna.distributions import (
    IntDistribution,
    FloatDistribution,
    CategoricalDistribution
)

start_time = time.time()

client = MlflowClient()

PARENT_RUN_ID = "bbd61caa77594b79b520968abadf0b62"

PARENT_MODEL_URI = (
    f"runs:/{PARENT_RUN_ID}/"
    "xgb_optuna_full_candidate"
)

parent_run = client.get_run(PARENT_RUN_ID)

EXPERIMENT_ID = parent_run.info.experiment_id

STUDY_ID = "xgb_round2_3m_v31_sample25"

MAX_TRIALS = 12

TIMEOUT_SECONDS = 7200

SAMPLE_FRACTION = 0.25

MIN_PRECISION = 0.60

TARGET_RECALL = 0.70

TARGET_F2 = 0.67

SEED = 42

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_xgb_round2_label"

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
print("XGBOOST ADVANCED OPTUNA ROUND 2")
print("=" * 70)

print("Maximum trials:", MAX_TRIALS)

print("Optuna time budget:", TIMEOUT_SECONDS)

print("Sample fraction:", SAMPLE_FRACTION)


# ============================================================
# 1. Verify successful smoke test
# ============================================================

smoke_runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        "tags.mlflow.runName = 'mrt_xgb_round2_3m_smoke'"
        " AND tags.smoke_complete = 'true'"
        " AND attributes.status = 'FINISHED'"
    ),

    max_results=10
)

assert smoke_runs, (
    "Successful XGBoost Round-2 smoke test not found"
)

print("Smoke test verification: PASSED")


# ============================================================
# 2. Verify dataset versions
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


verify_versions()

print("Dataset version verification: PASSED")


# ============================================================
# 3. Optuna search space
# ============================================================

distributions = {

    "max_depth": IntDistribution(6, 12),

    "n_estimators": CategoricalDistribution(
        [100, 150, 200, 300, 400]
    ),

    "learning_rate": FloatDistribution(
        0.02, 0.15, log=True
    ),

    "min_child_weight": IntDistribution(1, 30),

    "subsample": FloatDistribution(0.70, 1.0),

    "colsample_bytree": FloatDistribution(0.60, 1.0),

    "gamma": FloatDistribution(0.0, 5.0),

    "reg_alpha": FloatDistribution(0.0, 5.0),

    "reg_lambda": FloatDistribution(
        1.0, 30.0, log=True
    ),

    "class_weighting": CategoricalDistribution([

        "unweighted",

        "light",

        "moderate",

        "balanced"
    ])
}

study = optuna.create_study(

    study_name=STUDY_ID,

    direction="maximize",

    sampler=optuna.samplers.TPESampler(

        seed=SEED,

        n_startup_trials=4
    )
)


# ============================================================
# 4. Recover previously completed trials
# ============================================================

existing_runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        f"tags.xgb_round2_study_id = '{STUDY_ID}'"
    ),

    max_results=100
)

running_runs = [

    r for r in existing_runs

    if r.info.status in ("RUNNING", "SCHEDULED")
]

assert not running_runs, (

    "An existing Round-2 trial is marked active. "
    "Inspect its MLflow status before restarting."
)

completed_runs = [

    r for r in existing_runs

    if r.info.status == "FINISHED"

    and r.data.tags.get("trial_complete") == "true"
]

completed_runs.sort(

    key=lambda r: int(
        r.data.params["study_trial_number"]
    )
)

for run in completed_runs:

    recovered_params = {}

    for name, distribution in distributions.items():

        value = run.data.params[name]

        if isinstance(distribution, IntDistribution):

            value = int(value)

        elif isinstance(
            distribution,
            FloatDistribution
        ):

            value = float(value)

        elif name == "n_estimators":

            value = int(value)

        recovered_params[name] = value

    recovered_trial = optuna.trial.create_trial(

        params=recovered_params,

        distributions=distributions,

        value=float(
            run.data.metrics["optuna_objective"]
        )
    )

    study.add_trial(recovered_trial)

remaining_trials = max(

    0,

    MAX_TRIALS - len(completed_runs)
)

print("\nRecovered trials:", len(completed_runs))

print("Remaining trials:", remaining_trials)


# ============================================================
# 5. Run tuning only when trials remain
# ============================================================

train_prepared = None
validation_prepared = None

if remaining_trials > 0:

    try:

        # ====================================================
        # 5A. Load previous fitted preprocessing
        # ====================================================

        previous_pipeline = mlflow.spark.load_model(
            PARENT_MODEL_URI
        )

        assert isinstance(
            previous_pipeline,
            PipelineModel
        )

        previous_xgb = previous_pipeline.stages[-1]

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

        assert isinstance(FEATURE_COLUMN, str)

        assert FEATURE_COLUMN

        NUM_WORKERS = int(

            get_previous_param(
                ["num_workers"],
                1
            )
        )

        assert NUM_WORKERS >= 1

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

        print("Feature column:", FEATURE_COLUMN)

        print("XGBoost workers:", NUM_WORKERS)

        print(
            "Sparse optimization:",
            SPARSE_OPTIMIZATION
        )


        # ====================================================
        # 5B. Reconstruct TRAIN and VALIDATION
        # ====================================================

        features = spark.read.table(FEATURE_TABLE)

        ground_truth = spark.read.table(
            GROUND_TRUTH_TABLE
        )

        temporal_split = spark.read.table(
            SPLIT_TABLE
        )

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


        # ====================================================
        # 5C. Deterministic 25% sample
        # ====================================================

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


        def population_stats(df, name):

            stats = df.agg(

                F.count("*").alias("rows"),

                F.countDistinct(
                    *KEY_COLUMNS
                ).alias("unique_keys"),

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

            ).first()

            assert stats["rows"] == stats["unique_keys"]

            assert stats["positives"] > 0

            assert stats["negatives"] > 0

            assert (

                stats["positives"] + stats["negatives"]

                == stats["rows"]
            )

            print(f"\n{name} SAMPLE VERIFIED")

            print("Rows:", stats["rows"])

            print("Positives:", stats["positives"])

            print("Negatives:", stats["negatives"])

            return stats


        print("\nPreparing 25% TRAIN sample...")

        train_prepared = prepare_features(

            train_raw

        ).persist(StorageLevel.DISK_ONLY)

        train_stats = population_stats(

            train_prepared,

            "TRAIN"
        )

        print("\nPreparing 25% VALIDATION sample...")

        validation_prepared = prepare_features(

            validation_raw

        ).persist(StorageLevel.DISK_ONLY)

        validation_stats = population_stats(

            validation_prepared,

            "VALIDATION"
        )

        assert 1900000 <= train_stats["rows"] <= 2200000

        assert 400000 <= validation_stats["rows"] <= 470000

        # Same deterministic validation sample as RF Cell 39
        assert validation_stats["positives"] == 16752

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

        print(
            "Feature vector dimension:",
            feature_dimension
        )

        imbalance_ratio = (

            train_stats["negatives"]

            / train_stats["positives"]
        )

        class_weights = {

            "unweighted": 1.0,

            "light": imbalance_ratio ** 0.25,

            "moderate": math.sqrt(imbalance_ratio),

            "balanced": imbalance_ratio
        }

        print("\nClass weights:", class_weights)


        # ====================================================
        # 5D. Seed promising configurations
        # ====================================================

        if not completed_runs:

            queued_trials = [

                {
                    "max_depth": 8,
                    "n_estimators": 150,
                    "learning_rate": 0.08,
                    "min_child_weight": 5,
                    "subsample": 0.85,
                    "colsample_bytree": 0.85,
                    "gamma": 0.1,
                    "reg_alpha": 0.1,
                    "reg_lambda": 5.0,
                    "class_weighting": "unweighted"
                },

                {
                    "max_depth": 10,
                    "n_estimators": 200,
                    "learning_rate": 0.05,
                    "min_child_weight": 10,
                    "subsample": 0.8,
                    "colsample_bytree": 0.8,
                    "gamma": 0.5,
                    "reg_alpha": 0.5,
                    "reg_lambda": 10.0,
                    "class_weighting": "light"
                },

                {
                    "max_depth": 8,
                    "n_estimators": 300,
                    "learning_rate": 0.04,
                    "min_child_weight": 5,
                    "subsample": 0.9,
                    "colsample_bytree": 0.9,
                    "gamma": 0.0,
                    "reg_alpha": 0.1,
                    "reg_lambda": 5.0,
                    "class_weighting": "moderate"
                },

                {
                    "max_depth": 12,
                    "n_estimators": 150,
                    "learning_rate": 0.08,
                    "min_child_weight": 15,
                    "subsample": 0.75,
                    "colsample_bytree": 0.75,
                    "gamma": 1.0,
                    "reg_alpha": 1.0,
                    "reg_lambda": 15.0,
                    "class_weighting": "unweighted"
                }
            ]

            for params in queued_trials:

                study.enqueue_trial(params)


        # ====================================================
        # 6. Optuna objective
        # ====================================================

        def objective(trial):

            trial_start = time.time()

            params = {}

            for name, distribution in (
                distributions.items()
            ):

                if isinstance(
                    distribution,
                    IntDistribution
                ):

                    params[name] = trial.suggest_int(

                        name,

                        distribution.low,

                        distribution.high,

                        step=distribution.step
                    )

                elif isinstance(
                    distribution,
                    FloatDistribution
                ):

                    params[name] = trial.suggest_float(

                        name,

                        distribution.low,

                        distribution.high,

                        log=distribution.log
                    )

                else:

                    params[name] = trial.suggest_categorical(

                        name,

                        list(distribution.choices)
                    )

            weighting = params["class_weighting"]

            positive_weight = class_weights[weighting]

            estimator_params = {

                key: value

                for key, value in params.items()

                if key != "class_weighting"
            }

            trial_scores = None

            print("\n" + "=" * 70)

            print("Starting Optuna trial:", trial.number)

            print("Parameters:", params)

            print("Positive class weight:", positive_weight)

            verify_versions()

            try:

                with mlflow.start_run(

                    experiment_id=EXPERIMENT_ID,

                    run_name=(
                        "mrt_xgb_round2_3m_sample25_"
                        f"trial_{trial.number:02d}"
                    )

                ) as active_run:

                    mlflow.set_tags({

                        "model_family": "xgboost",

                        "experiment_stage":
                            "optuna_round2_tuning",

                        "xgb_round2_study_id": STUDY_ID,

                        "trial_complete": "false",

                        "sample_training": "true",

                        "smoke_test": "false",

                        "do_not_register_champion": "true"
                    })

                    mlflow.log_params({

                        **params,

                        "study_trial_number": trial.number,

                        "parent_run_id": PARENT_RUN_ID,

                        "sample_fraction": SAMPLE_FRACTION,

                        "feature_source_version": 31,

                        "ground_truth_table_version": 3,

                        "temporal_split_table_version": 0,

                        "scale_pos_weight": positive_weight,

                        "num_workers": NUM_WORKERS,

                        "tree_method": "hist",

                        "random_state": SEED,

                        "min_precision": MIN_PRECISION,

                        "target_recall": TARGET_RECALL,

                        "train_sample_rows":
                            train_stats["rows"],

                        "validation_sample_rows":
                            validation_stats["rows"],

                        "train_sample_positives":
                            train_stats["positives"],

                        "validation_sample_positives":
                            validation_stats["positives"],

                        "feature_dimension": feature_dimension
                    })

                    estimator = SparkXGBClassifier(

                        features_col=FEATURE_COLUMN,

                        label_col=LABEL_COLUMN,

                        probability_col="probability",

                        prediction_col="prediction",

                        raw_prediction_col="rawPrediction",

                        num_workers=NUM_WORKERS,

                        enable_sparse_data_optim=(
                            SPARSE_OPTIMIZATION
                        ),

                        missing=MISSING_VALUE,

                        scale_pos_weight=positive_weight,

                        tree_method="hist",

                        random_state=SEED,

                        **estimator_params
                    )

                    fit_start = time.time()

                    model = estimator.fit(
                        train_prepared
                    )

                    fit_minutes = (

                        time.time() - fit_start

                    ) / 60

                    print(
                        "Fit runtime:",
                        round(fit_minutes, 2),
                        "minutes"
                    )


                    # ========================================
                    # Score validation sample
                    # ========================================

                    trial_scores = (

                        model.transform(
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

                    # Collect only labels and scalar scores.
                    # Never collect account IDs or feature vectors.

                    score_pdf = (

                        trial_scores

                        .limit(500001)

                        .toPandas()
                    )

                    assert len(score_pdf) <= 500000

                    assert (

                        len(score_pdf)

                        == validation_stats["rows"]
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

                    assert np.isin(
                        y_true, [0, 1]
                    ).all()

                    assert (

                        int(y_true.sum())

                        == validation_stats["positives"]
                    )


                    # ========================================
                    # Ranking metrics
                    # ========================================

                    evaluator = BinaryClassificationEvaluator(

                        labelCol=LABEL_COLUMN,

                        rawPredictionCol="score",

                        numBins=1000
                    )

                    pr_auc = evaluator.evaluate(

                        trial_scores,

                        {
                            evaluator.metricName:
                                "areaUnderPR"
                        }
                    )

                    roc_auc = evaluator.evaluate(

                        trial_scores,

                        {
                            evaluator.metricName:
                                "areaUnderROC"
                        }
                    )


                    # ========================================
                    # Exact threshold optimization
                    # ========================================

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

                    eligible_indices = np.flatnonzero(

                        precision >= MIN_PRECISION
                    )

                    constraint_met = (

                        eligible_indices.size > 0
                    )

                    if constraint_met:

                        ordering = np.lexsort((

                            precision[eligible_indices],

                            recall[eligible_indices],

                            f2[eligible_indices]
                        ))

                        best_index = int(

                            eligible_indices[ordering[-1]]
                        )

                        # Every feasible trial ranks above
                        # every infeasible trial.

                        objective_value = (

                            1.0 + float(f2[best_index])
                        )

                    else:

                        penalized_f2 = (

                            f2

                            * np.minimum(

                                precision / MIN_PRECISION,

                                1.0
                            )
                        )

                        best_index = int(

                            np.argmax(penalized_f2)
                        )

                        objective_value = float(

                            penalized_f2[best_index]
                        )

                    threshold = float(

                        thresholds[best_index]
                    )

                    predicted = (

                        y_score >= threshold

                    ).astype(int)

                    tp = int(np.sum(

                        (predicted == 1)

                        & (y_true == 1)
                    ))

                    fp = int(np.sum(

                        (predicted == 1)

                        & (y_true == 0)
                    ))

                    fn = int(np.sum(

                        (predicted == 0)

                        & (y_true == 1)
                    ))

                    tn = int(np.sum(

                        (predicted == 0)

                        & (y_true == 0)
                    ))

                    assert (

                        tp + fp + fn + tn

                        == validation_stats["rows"]
                    )

                    selected_precision = (

                        tp / (tp + fp)

                        if tp + fp else 0.0
                    )

                    selected_recall = (

                        tp / (tp + fn)
                    )

                    selected_f1 = (

                        2 * selected_precision
                        * selected_recall

                        / (
                            selected_precision
                            + selected_recall
                        )

                        if (
                            selected_precision
                            + selected_recall
                        ) else 0.0
                    )

                    selected_f2 = float(f2[best_index])


                    # ========================================
                    # Recall-focused scenarios
                    # ========================================

                    scenario_results = []

                    for floor in [

                        0.50, 0.60, 0.70, 0.80, 0.90
                    ]:

                        indices = np.flatnonzero(

                            precision >= floor
                        )

                        if indices.size == 0:

                            scenario_results.append({

                                "minimum_precision": floor,

                                "constraint_met": False
                            })

                            continue

                        order = np.lexsort((

                            precision[indices],

                            f2[indices],

                            recall[indices]
                        ))

                        i = int(indices[order[-1]])

                        scenario_results.append({

                            "minimum_precision": floor,

                            "constraint_met": True,

                            "threshold": float(
                                thresholds[i]
                            ),

                            "precision": float(
                                precision[i]
                            ),

                            "recall": float(recall[i]),

                            "f2": float(f2[i])
                        })

                    max_recall_at_precision60 = (

                        float(np.max(

                            recall[eligible_indices]
                        ))

                        if constraint_met else 0.0
                    )


                    # ========================================
                    # Persist every completed trial
                    # ========================================

                    metrics = {

                        "pr_auc": float(pr_auc),

                        "roc_auc": float(roc_auc),

                        "precision": selected_precision,

                        "recall": selected_recall,

                        "f1": selected_f1,

                        "f2": selected_f2,

                        "best_threshold": threshold,

                        "confusion_tp": tp,

                        "confusion_fp": fp,

                        "confusion_fn": fn,

                        "confusion_tn": tn,

                        "max_recall_at_precision60":
                            max_recall_at_precision60,

                        "predicted_churn_pct": (

                            100 * (tp + fp)

                            / len(y_true)
                        ),

                        "optuna_objective": objective_value,

                        "fit_minutes": fit_minutes,

                        "runtime_minutes": (

                            time.time() - trial_start

                        ) / 60
                    }

                    mlflow.log_metrics(metrics)

                    mlflow.log_param(

                        "precision_constraint_met",

                        str(constraint_met).lower()
                    )

                    mlflow.log_dict(

                        {
                            "precision_floor_scenarios":
                                scenario_results
                        },

                        "recall_scenarios.json"
                    )

                    verify_versions()

                    mlflow.set_tag(

                        "trial_complete",

                        "true"
                    )

                    print(
                        "Completed trial:",
                        trial.number
                    )

                    print(
                        "Run ID:",
                        active_run.info.run_id
                    )

                    print("Precision:", selected_precision)

                    print("Recall:", selected_recall)

                    print("F2:", selected_f2)

                    print("PR-AUC:", pr_auc)

                    print("ROC-AUC:", roc_auc)

                    print("False negatives:", fn)

                    print("False positives:", fp)

                    print(
                        "Precision constraint met:",
                        constraint_met
                    )

                    print(
                        "Maximum recall at 60% precision:",
                        max_recall_at_precision60
                    )

                    return objective_value

            finally:

                if trial_scores is not None:

                    trial_scores.unpersist()


        # ====================================================
        # 7. Run Optuna sequentially
        # ====================================================

        print("\n" + "=" * 70)

        print("OPTUNA ROUND-2 TRAINING STARTED")

        print("=" * 70)

        study.optimize(

            objective,

            n_trials=remaining_trials,

            timeout=TIMEOUT_SECONDS,

            n_jobs=1,

            gc_after_trial=True
        )

    finally:

        if train_prepared is not None:

            train_prepared.unpersist()

        if validation_prepared is not None:

            validation_prepared.unpersist()


# ============================================================
# 8. Retrieve all successfully completed trials
# ============================================================

final_runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(

        f"tags.xgb_round2_study_id = '{STUDY_ID}'"

        " AND tags.trial_complete = 'true'"

        " AND attributes.status = 'FINISHED'"
    ),

    max_results=100
)

assert final_runs, "No completed Optuna trials found"

results = []

for run in final_runs:

    results.append({

        "trial": int(
            run.data.params["study_trial_number"]
        ),

        "run_id": run.info.run_id,

        **{

            key: run.data.params.get(key)

            for key in distributions
        },

        "scale_pos_weight": float(
            run.data.params["scale_pos_weight"]
        ),

        "precision_constraint_met": (

            run.data.params.get(

                "precision_constraint_met", ""

            ).lower() == "true"
        ),

        **run.data.metrics
    })

xgb_round2_results_df = pd.DataFrame(
    results
)

xgb_round2_results_df = (

    xgb_round2_results_df.sort_values(

        [

            "precision_constraint_met",

            "optuna_objective",

            "recall",

            "pr_auc"
        ],

        ascending=False
    )

    .reset_index(drop=True)
)

display(xgb_round2_results_df)

best = xgb_round2_results_df.iloc[0]

print("\n" + "=" * 70)

print("XGBOOST OPTUNA ROUND 2 COMPLETED")

print("=" * 70)

print("Completed trials:", len(final_runs))

print("Recovered trials:", len(completed_runs))

print("Best trial run ID:", best["run_id"])

print("\n=== BEST PARAMETERS ===")

for key in distributions:

    print(key, ":", best[key])

print("Scale positive weight:", best["scale_pos_weight"])

print("\n=== BEST METRICS ===")

for key in [

    "best_threshold",

    "precision",

    "recall",

    "f1",

    "f2",

    "pr_auc",

    "roc_auc",

    "confusion_tp",

    "confusion_fp",

    "confusion_fn",

    "max_recall_at_precision60",

    "precision_constraint_met"
]:

    print(key, ":", best[key])

print(

    "Benchmark achieved:",

    bool(

        best["precision"] >= MIN_PRECISION

        and best["recall"] >= TARGET_RECALL

        and best["f2"] >= TARGET_F2

        and best["pr_auc"] >= 0.60
    )
)

print("Models registered: 0")

print(

    "Total runtime (minutes):",

    round((time.time() - start_time) / 60, 2)
)
