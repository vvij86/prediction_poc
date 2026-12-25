# ============================================================
# CELL 39 - RANDOM FOREST OPTUNA HYPERPARAMETER TUNING
# 3-month prediction horizon
# 25% representative sample
# Sequential execution
# Resume completed trials from MLflow
# ============================================================

import time
import math
import optuna
import mlflow
import mlflow.spark
import pandas as pd

from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark import StorageLevel

start_time = time.time()

# ============================================================
# 1. Experiment configuration
# ============================================================

EXPERIMENT_ID = "1074067138973232"

STUDY_ID = "rf_optuna_3m_v31_sample25_round01"

SAMPLE_FRACTION = 0.25

MIN_PRECISION = 0.60

TARGET_RECALL = 0.70

MAX_TRIALS = 10

TIMEOUT_SECONDS = 7200

SEED = 42

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_rf_optuna_label"

WEIGHT_COLUMN = "_rf_optuna_weight"

client = MlflowClient()

print("=" * 70)
print("RANDOM FOREST OPTUNA HYPERPARAMETER TUNING")
print("=" * 70)

print("Study ID:", STUDY_ID)
print("Sample fraction:", SAMPLE_FRACTION)
print("Maximum trials:", MAX_TRIALS)
print("Time budget (minutes):", TIMEOUT_SECONDS / 60)
print("Minimum desired precision:", MIN_PRECISION)
print("Target recall:", TARGET_RECALL)

# ============================================================
# 2. Retrieve original Random Forest baseline
# ============================================================

runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        "attributes.status = 'FINISHED' "
        "AND tags.`mlflow.runName` = "
        "'mrt_preliminary_random_forest_3m_unweighted'"
    )

)

assert len(runs) == 1

baseline_run = runs[0]

baseline_run_id = baseline_run.info.run_id

baseline_params = baseline_run.data.params

print("\nBaseline run ID:", baseline_run_id)

print(
    "Baseline PR-AUC:",
    baseline_run.data.metrics["pr_auc"]
)

# ============================================================
# 3. Verify dataset versions
# ============================================================

dataset_specs = [

    ("features", "feature_source_table", 31),

    ("ground_truth", "ground_truth_table", 3),

    ("temporal_split", "temporal_split_table", 0)

]


def verify_versions():

    for name, table_key, expected in dataset_specs:

        table_name = baseline_params[table_key]

        version = int(

            spark.sql(
                f"DESCRIBE HISTORY {table_name} LIMIT 1"
            )

            .select("version")

            .first()["version"]

        )

        assert version == expected, (
            f"{name}: Expected version {expected}, "
            f"found {version}"
        )

        print(name, "| Version:", version, "| PASSED")


verify_versions()

# ============================================================
# 4. Define Optuna search space
# ============================================================

search_space = {

    "num_trees":

        optuna.distributions.CategoricalDistribution(
            [20, 40, 60]
        ),

    "max_depth":

        optuna.distributions.IntDistribution(
            6, 10
        ),

    "max_bins":

        optuna.distributions.CategoricalDistribution(
            [32, 64]
        ),

    "min_instances_per_node":

        optuna.distributions.CategoricalDistribution(
            [20, 25, 50, 100]
        ),

    "feature_subset_strategy":

        optuna.distributions.CategoricalDistribution(
            ["sqrt", "log2"]
        ),

    "subsampling_rate":

        optuna.distributions.CategoricalDistribution(
            [0.7, 0.8, 1.0]
        ),

    "class_weighting":

        optuna.distributions.CategoricalDistribution(

            [
                "unweighted",
                "moderate",
                "balanced"
            ]

        )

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
# 5. Recover completed trials after cluster restart
# ============================================================

previous_runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        f"tags.`rf_optuna_study_id` = '{STUDY_ID}'"
    ),

    max_results=1000

)

running_runs = [

    run for run in previous_runs

    if run.info.status in ("RUNNING", "SCHEDULED")

]

assert not running_runs, (
    "A previous Optuna run is still marked active. "
    "Inspect the existing MLflow run before continuing."
)

completed_runs = [

    run for run in previous_runs

    if run.info.status == "FINISHED"

    and run.data.tags.get("trial_complete") == "true"

]

completed_runs.sort(
    key=lambda run: run.info.start_time
)

rf_optuna_results = []


def convert_parameter(name, value):

    distribution = search_space[name]

    if isinstance(
        distribution,
        optuna.distributions.IntDistribution
    ):

        return int(value)

    if isinstance(
        distribution,
        optuna.distributions.CategoricalDistribution
    ):

        for choice in distribution.choices:

            if str(choice) == str(value):

                return choice

    raise ValueError(
        f"Cannot restore parameter {name}: {value}"
    )


for run in completed_runs:

    recovered_params = {

        name: convert_parameter(

            name,

            run.data.params[name]

        )

        for name in search_space

    }

    recovered_metrics = run.data.metrics

    assert int(

        run.data.params["feature_source_version"]

    ) == 31

    assert float(

        run.data.params["sample_fraction"]

    ) == SAMPLE_FRACTION

    assert float(

        run.data.params["min_precision_target"]

    ) == MIN_PRECISION

    assert (

        run.data.params["baseline_run_id"]

        == baseline_run_id

    )

    study.add_trial(

        optuna.trial.create_trial(

            params=recovered_params,

            distributions=search_space,

            value=float(
                recovered_metrics["optuna_objective"]
            ),

            user_attrs={

                "mlflow_run_id": run.info.run_id

            }

        )

    )

    rf_optuna_results.append({

        **recovered_params,

        **recovered_metrics,

        "precision_constraint_met":

            run.data.params[
                "precision_constraint_met"
            ].lower() == "true",

        "run_id": run.info.run_id,

        "reused_trial": True

    })

print("\nRecovered completed trials:", len(completed_runs))

# ============================================================
# 6. Queue initial configurations
# ============================================================

if not completed_runs:

    initial_trials = [

        {

            "num_trees": 20,

            "max_depth": 6,

            "max_bins": 64,

            "min_instances_per_node": 25,

            "feature_subset_strategy": "sqrt",

            "subsampling_rate": 0.8,

            "class_weighting": "unweighted"

        },

        {

            "num_trees": 40,

            "max_depth": 8,

            "max_bins": 64,

            "min_instances_per_node": 25,

            "feature_subset_strategy": "sqrt",

            "subsampling_rate": 0.8,

            "class_weighting": "moderate"

        },

        {

            "num_trees": 40,

            "max_depth": 8,

            "max_bins": 64,

            "min_instances_per_node": 50,

            "feature_subset_strategy": "sqrt",

            "subsampling_rate": 0.8,

            "class_weighting": "unweighted"

        },

        {

            "num_trees": 40,

            "max_depth": 9,

            "max_bins": 64,

            "min_instances_per_node": 50,

            "feature_subset_strategy": "sqrt",

            "subsampling_rate": 0.8,

            "class_weighting": "balanced"

        }

    ]

    for configuration in initial_trials:

        study.enqueue_trial(configuration)

remaining_trials = max(

    0,

    MAX_TRIALS - len(completed_runs)

)

print("Remaining trials:", remaining_trials)

# ============================================================
# 7. Prepare representative dataset
# ============================================================

if remaining_trials > 0:

    features = spark.read.table(
        baseline_params["feature_source_table"]
    )

    ground_truth = spark.read.table(
        baseline_params["ground_truth_table"]
    )

    temporal_split = spark.read.table(
        baseline_params["temporal_split_table"]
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

    split_column = next(

        (
            col for col in split_candidates
            if col in temporal_split.columns
        ),

        None

    )

    assert split_column is not None

    horizon_candidates = [

        "horizon_months",
        "prediction_horizon_months",
        "target_horizon_months",
        "prediction_horizon",
        "horizon",
        "target_column"

    ]

    horizon_column = next(

        (
            col for col in horizon_candidates
            if col in temporal_split.columns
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

    sample_condition = (

        F.pmod(

            F.xxhash64(
                *[F.col(c) for c in KEY_COLUMNS]
            ),

            F.lit(10000)

        ) < int(SAMPLE_FRACTION * 10000)

    )

    sampled_assignment = split_assignment.filter(

        sample_condition

    )

    sampled_df = (

        features

        .drop(

            TARGET_COLUMN,

            "_split_label",

            "_evaluation_split"

        )

        .join(

            sampled_assignment,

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

    train_sample = sampled_df.filter(

        F.col("_evaluation_split") == "TRAIN"

    )

    validation_sample = sampled_df.filter(

        F.col("_evaluation_split") == "VALIDATION"

    )

    # ========================================================
    # 8. Reuse original preprocessing pipeline
    # ========================================================

    original_pipeline = mlflow.spark.load_model(

        f"runs:/{baseline_run_id}/pipeline_model"

    )

    original_rf = original_pipeline.stages[-1]

    assert (

        type(original_rf).__name__

        == "RandomForestClassificationModel"

    )

    assert original_rf.numFeatures == 546

    FEATURE_COLUMN = original_rf.getFeaturesCol()

    preprocessor = PipelineModel(

        stages=original_pipeline.stages[:-1]

    )

    print("\nOriginal RF preprocessing pipeline loaded")

    def prepare_features(raw_df):

        labels = raw_df.select(

            *KEY_COLUMNS,

            LABEL_COLUMN

        )

        return (

            preprocessor

            .transform(

                raw_df.drop(

                    LABEL_COLUMN,

                    "_evaluation_split"

                )

            )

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

    # Disk-backed caching reduces memory pressure.
    # Preprocessing is performed once, not every trial.

    train_prepared = prepare_features(

        train_sample

    ).persist(StorageLevel.DISK_ONLY)

    validation_prepared = prepare_features(

        validation_sample

    ).persist(StorageLevel.DISK_ONLY)

    # ========================================================
    # 9. Materialize and verify sample populations
    # ========================================================

    def verify_sample(df, split_name):

        stats = df.agg(

            F.count("*").alias("rows"),

            F.countDistinct(
                *KEY_COLUMNS
            ).alias("unique_rows"),

            F.sum(

                F.when(
                    F.col(LABEL_COLUMN) == 1,
                    1
                ).otherwise(0)

            ).alias("positive"),

            F.sum(

                F.when(
                    F.col(LABEL_COLUMN) == 0,
                    1
                ).otherwise(0)

            ).alias("negative")

        ).first().asDict()

        assert stats["rows"] == stats["unique_rows"]

        assert stats["positive"] > 0

        assert stats["negative"] > 0

        assert (

            stats["positive"] + stats["negative"]

            == stats["rows"]

        )

        first_vector = df.select(

            FEATURE_COLUMN

        ).first()[FEATURE_COLUMN]

        assert first_vector.size == 546

        print("\n", split_name)

        print("Rows:", stats["rows"])

        print("Positive:", stats["positive"])

        print("Negative:", stats["negative"])

        print(

            "Churn percentage:",

            round(
                100 * stats["positive"] / stats["rows"],
                4
            )

        )

        return stats

    try:

        train_stats = verify_sample(

            train_prepared,

            "25% TRAIN SAMPLE"

        )

        validation_stats = verify_sample(

            validation_prepared,

            "25% VALIDATION SAMPLE"

        )

        assert abs(

            train_stats["positive"] / train_stats["rows"]

            - 211074 / 8298008

        ) < 0.005

        assert abs(

            validation_stats["positive"]

            / validation_stats["rows"]

            - 67610 / 1750292

        ) < 0.005

        assert abs(

            train_stats["rows"] / 8298008

            - SAMPLE_FRACTION

        ) < 0.01

        assert abs(

            validation_stats["rows"] / 1750292

            - SAMPLE_FRACTION

        ) < 0.01

        for previous_run in completed_runs:

            assert int(

                previous_run.data.params[
                    "train_sample_rows"
                ]

            ) == train_stats["rows"]

            assert int(

                previous_run.data.params[
                    "validation_sample_rows"
                ]

            ) == validation_stats["rows"]

        print("\nSample population verification: PASSED")

        # ====================================================
        # 10. Define candidate classification thresholds
        # ====================================================

        thresholds = sorted(set([

            0.001, 0.005, 0.010, 0.015, 0.020,

            0.025, 0.030, 0.032, 0.033, 0.034,

            0.035, 0.036, 0.038, 0.040, 0.045,

            0.050, 0.055, 0.060, 0.065, 0.070,

            0.075, 0.080, 0.085, 0.090, 0.095,

            0.100, 0.125, 0.150, 0.175, 0.200,

            0.225, 0.250, 0.275, 0.300, 0.350,

            0.400, 0.450, 0.500, 0.550, 0.600,

            0.650, 0.700, 0.750, 0.800, 0.850,

            0.900, 0.950, 0.975, 0.990

        ]))

        print(
            "Threshold configurations per trial:",
            len(thresholds)
        )

        # ====================================================
        # 11. Define Optuna objective
        # ====================================================

        def objective(trial):

            trial_start = time.time()

            print("\n" + "=" * 70)

            print("STARTING OPTUNA TRIAL:", trial.number)

            trial_params = {

                "num_trees":

                    trial.suggest_categorical(
                        "num_trees",
                        [20, 40, 60]
                    ),

                "max_depth":

                    trial.suggest_int(
                        "max_depth",
                        6,
                        10
                    ),

                "max_bins":

                    trial.suggest_categorical(
                        "max_bins",
                        [32, 64]
                    ),

                "min_instances_per_node":

                    trial.suggest_categorical(

                        "min_instances_per_node",

                        [20, 25, 50, 100]

                    ),

                "feature_subset_strategy":

                    trial.suggest_categorical(

                        "feature_subset_strategy",

                        ["sqrt", "log2"]

                    ),

                "subsampling_rate":

                    trial.suggest_categorical(

                        "subsampling_rate",

                        [0.7, 0.8, 1.0]

                    ),

                "class_weighting":

                    trial.suggest_categorical(

                        "class_weighting",

                        [

                            "unweighted",

                            "moderate",

                            "balanced"

                        ]

                    )

            }

            print("Parameters:", trial_params)

            weighting = trial_params["class_weighting"]

            # ================================================
            # 12. Calculate class weights from TRAIN only
            # ================================================

            if weighting == "unweighted":

                positive_weight = 1.0

                negative_weight = 1.0

            elif weighting == "moderate":

                positive_weight = math.sqrt(

                    train_stats["negative"]

                    / train_stats["positive"]

                )

                negative_weight = 1.0

            else:

                positive_weight = (

                    train_stats["rows"]

                    / (2.0 * train_stats["positive"])

                )

                negative_weight = (

                    train_stats["rows"]

                    / (2.0 * train_stats["negative"])

                )

            weighted_train = train_prepared.withColumn(

                WEIGHT_COLUMN,

                F.when(

                    F.col(LABEL_COLUMN) == 1,

                    F.lit(positive_weight)

                ).otherwise(

                    F.lit(negative_weight)

                )

            )

            estimator = RandomForestClassifier(

                featuresCol=FEATURE_COLUMN,

                labelCol=LABEL_COLUMN,

                weightCol=WEIGHT_COLUMN,

                numTrees=trial_params["num_trees"],

                maxDepth=trial_params["max_depth"],

                maxBins=trial_params["max_bins"],

                minInstancesPerNode=trial_params[
                    "min_instances_per_node"
                ],

                featureSubsetStrategy=trial_params[
                    "feature_subset_strategy"
                ],

                subsamplingRate=trial_params[
                    "subsampling_rate"
                ],

                seed=SEED

            )

            # ================================================
            # 13. Track each Optuna trial in MLflow
            # ================================================

            assert mlflow.active_run() is None

            with mlflow.start_run(

                experiment_id=EXPERIMENT_ID,

                run_name=(
                    f"mrt_rf_optuna_3m_sample25_"
                    f"trial_{trial.number:02d}"
                )

            ) as active_run:

                run_id = active_run.info.run_id

                mlflow.set_tags({

                    "algorithm": "random_forest",

                    "experiment_stage":

                        "optuna_hyperparameter_tuning",

                    "rf_optuna_study_id": STUDY_ID,

                    "smoke_test": "false",

                    "sample_training": "true",

                    "do_not_register_champion": "true"

                })

                mlflow.log_params({

                    **trial_params,

                    "baseline_run_id": baseline_run_id,

                    "optuna_study_id": STUDY_ID,

                    "trial_number": trial.number,

                    "sample_fraction": SAMPLE_FRACTION,

                    "sample_method": "xxhash64_account_snapshot",

                    "prediction_horizon": "3_month",

                    "feature_source_table":

                        baseline_params["feature_source_table"],

                    "feature_source_version": 31,

                    "ground_truth_table":

                        baseline_params["ground_truth_table"],

                    "ground_truth_table_version": 3,

                    "temporal_split_table":

                        baseline_params["temporal_split_table"],

                    "temporal_split_table_version": 0,

                    "train_sample_rows": train_stats["rows"],

                    "validation_sample_rows":

                        validation_stats["rows"],

                    "feature_dimension": 546,

                    "min_precision_target": MIN_PRECISION,

                    "target_recall": TARGET_RECALL,

                    "positive_class_weight": positive_weight,

                    "negative_class_weight": negative_weight,

                    "preprocessing_reused": True

                })

                # ============================================
                # 14. Train Random Forest
                # ============================================

                fit_start = time.time()

                rf_model = estimator.fit(weighted_train)

                fit_minutes = (

                    time.time() - fit_start

                ) / 60

                assert rf_model.numFeatures == 546

                print(

                    "Training completed in minutes:",

                    round(fit_minutes, 2)

                )

                scored = (

                    rf_model

                    .transform(validation_prepared)

                    .select(

                        LABEL_COLUMN,

                        "probability",

                        vector_to_array(

                            F.col("probability")

                        )[1].alias("churn_score")

                    )

                    .persist(StorageLevel.DISK_ONLY)

                )

                try:

                    # ========================================
                    # 15. Evaluate threshold configurations
                    # ========================================

                    score = F.col("churn_score")

                    label = F.col(LABEL_COLUMN)

                    aggregations = [

                        F.count("*").alias("rows"),

                        F.sum(

                            F.when(

                                score.isNull()

                                | F.isnan(score)

                                | (score < 0)

                                | (score > 1),

                                1

                            ).otherwise(0)

                        ).alias("invalid_scores")

                    ]

                    for i, threshold in enumerate(thresholds):

                        aggregations.extend([

                            F.sum(

                                F.when(

                                    (score >= threshold)

                                    & (label == 1),

                                    1

                                ).otherwise(0)

                            ).alias(f"tp_{i}"),

                            F.sum(

                                F.when(

                                    (score >= threshold)

                                    & (label == 0),

                                    1

                                ).otherwise(0)

                            ).alias(f"fp_{i}")

                        ])

                    result = scored.agg(

                        *aggregations

                    ).first().asDict()

                    assert (

                        result["rows"]

                        == validation_stats["rows"]

                    )

                    assert result["invalid_scores"] == 0

                    threshold_rows = []

                    for i, threshold in enumerate(thresholds):

                        tp = int(result[f"tp_{i}"])

                        fp = int(result[f"fp_{i}"])

                        fn = validation_stats["positive"] - tp

                        tn = validation_stats["negative"] - fp

                        precision = (

                            tp / (tp + fp)

                            if tp + fp > 0

                            else 0.0

                        )

                        recall = (

                            tp / validation_stats["positive"]

                        )

                        f1 = (

                            2 * tp / (2 * tp + fp + fn)

                            if 2 * tp + fp + fn > 0

                            else 0.0

                        )

                        f2 = (

                            5 * tp / (5 * tp + fp + 4 * fn)

                            if 5 * tp + fp + 4 * fn > 0

                            else 0.0

                        )

                        threshold_rows.append({

                            "threshold": float(threshold),

                            "precision": float(precision),

                            "recall": float(recall),

                            "f1": float(f1),

                            "f2": float(f2),

                            "tp": int(tp),

                            "fp": int(fp),

                            "fn": int(fn),

                            "tn": int(tn),

                            "predicted_churn": int(tp + fp),

                            "predicted_churn_pct":

                                float(

                                    100 * (tp + fp)

                                    / validation_stats["rows"]

                                )

                        })

                    threshold_df = pd.DataFrame(

                        threshold_rows

                    )

                    # ========================================
                    # 16. Select recall-focused operating point
                    # ========================================

                    eligible = threshold_df[

                        (threshold_df["precision"] >= MIN_PRECISION)

                        & (threshold_df["predicted_churn"] > 0)

                    ]

                    constraint_met = not eligible.empty

                    if constraint_met:

                        best = (

                            eligible

                            .sort_values(

                                ["f2", "recall", "precision"],

                                ascending=False

                            )

                            .iloc[0]

                            .to_dict()

                        )

                        # Every feasible trial outranks
                        # any precision-infeasible trial.

                        objective_value = (

                            1.0 + float(best["f2"])

                        )

                    else:

                        exploratory = threshold_df.copy()

                        exploratory["penalized_f2"] = (

                            exploratory["f2"]

                            * (

                                exploratory["precision"]

                                / MIN_PRECISION

                            ).clip(upper=1.0)

                        )

                        best = (

                            exploratory

                            .sort_values(

                                [

                                    "penalized_f2",

                                    "recall",

                                    "precision"

                                ],

                                ascending=False

                            )

                            .iloc[0]

                            .to_dict()

                        )

                        objective_value = float(

                            best["penalized_f2"]

                        )

                    evaluator = BinaryClassificationEvaluator(

                        labelCol=LABEL_COLUMN,

                        rawPredictionCol="probability"

                    )

                    pr_auc = evaluator.setMetricName(

                        "areaUnderPR"

                    ).evaluate(scored)

                    roc_auc = evaluator.setMetricName(

                        "areaUnderROC"

                    ).evaluate(scored)

                finally:

                    scored.unpersist()

                # ============================================
                # 17. Persist trial metrics and thresholds
                # ============================================

                elapsed_minutes = (

                    time.time() - trial_start

                ) / 60

                trial_metrics = {

                    "pr_auc": float(pr_auc),

                    "roc_auc": float(roc_auc),

                    "precision": float(best["precision"]),

                    "recall": float(best["recall"]),

                    "f1": float(best["f1"]),

                    "f2": float(best["f2"]),

                    "best_threshold": float(best["threshold"]),

                    "confusion_tp": float(best["tp"]),

                    "confusion_fp": float(best["fp"]),

                    "confusion_fn": float(best["fn"]),

                    "confusion_tn": float(best["tn"]),

                    "predicted_churn_pct":

                        float(best["predicted_churn_pct"]),

                    "optuna_objective": objective_value,

                    "fit_minutes": float(fit_minutes),

                    "runtime_minutes": float(elapsed_minutes)

                }

                mlflow.log_metrics(trial_metrics)

                mlflow.log_param(

                    "precision_constraint_met",

                    str(constraint_met).lower()

                )

                mlflow.log_dict(

                    {

                        "threshold_results": threshold_rows

                    },

                    "threshold_results.json"

                )

                verify_versions()

                mlflow.set_tag("trial_complete", "true")

            trial.set_user_attr(

                "mlflow_run_id",

                run_id

            )

            rf_optuna_results.append({

                **trial_params,

                **trial_metrics,

                "precision_constraint_met": constraint_met,

                "run_id": run_id,

                "reused_trial": False

            })

            print("\n=== TRIAL COMPLETED ===")

            print("Trial:", trial.number)

            print("Run ID:", run_id)

            print("Threshold:", best["threshold"])

            print("Precision:", round(best["precision"], 6))

            print("Recall:", round(best["recall"], 6))

            print("F2:", round(best["f2"], 6))

            print("PR-AUC:", round(pr_auc, 6))

            print("False negatives:", int(best["fn"]))

            print("False positives:", int(best["fp"]))

            print("Precision constraint met:", constraint_met)

            print("Objective value:", objective_value)

            print("Trial runtime:", round(elapsed_minutes, 2))

            del rf_model

            return objective_value

        # ====================================================
        # 18. Execute sequential Optuna search
        # ====================================================

        print("\n" + "=" * 70)

        print("STARTING ACTUAL OPTUNA SEARCH")

        print("=" * 70)

        study.optimize(

            objective,

            n_trials=remaining_trials,

            timeout=TIMEOUT_SECONDS,

            n_jobs=1

        )

    finally:

        train_prepared.unpersist()

        validation_prepared.unpersist()

# ============================================================
# 19. Consolidate completed trial results
# ============================================================

assert rf_optuna_results, "No completed Optuna trials"

rf_optuna_tuning_df = pd.DataFrame(

    rf_optuna_results

).sort_values(

    [

        "precision_constraint_met",

        "optuna_objective",

        "recall",

        "pr_auc"

    ],

    ascending=False

).reset_index(drop=True)

best_rf_optuna_result = (

    rf_optuna_tuning_df.iloc[0].to_dict()

)

rf_optuna_best_params = {

    name: best_rf_optuna_result[name]

    for name in search_space

}

# ============================================================
# 20. Display final results
# ============================================================

print("\n" + "=" * 70)

print("RANDOM FOREST OPTUNA TUNING COMPLETED")

print("=" * 70)

print("Total completed trials:", len(rf_optuna_tuning_df))

print("Reused trials:", len(completed_runs))

print("Best parameters:", rf_optuna_best_params)

print("Best trial run ID:", best_rf_optuna_result["run_id"])

print(

    "Precision constraint met:",

    best_rf_optuna_result["precision_constraint_met"]

)

print("Best F2:", best_rf_optuna_result["f2"])

print("Best recall:", best_rf_optuna_result["recall"])

print("Best precision:", best_rf_optuna_result["precision"])

print("Best PR-AUC:", best_rf_optuna_result["pr_auc"])

print(

    "Total runtime (minutes):",

    round(
        (time.time() - start_time) / 60,
        2
    )

)

print("Models registered: 0")

if not best_rf_optuna_result["precision_constraint_met"]:

    print(

        "WARNING: No tested candidate achieved "

        "the required 60% precision. "

        "The best result is exploratory only."

    )

display(

    rf_optuna_tuning_df[[

        "num_trees",

        "max_depth",

        "max_bins",

        "min_instances_per_node",

        "feature_subset_strategy",

        "subsampling_rate",

        "class_weighting",

        "best_threshold",

        "pr_auc",

        "roc_auc",

        "precision",

        "recall",

        "f1",

        "f2",

        "confusion_tp",

        "confusion_fp",

        "confusion_fn",

        "predicted_churn_pct",

        "precision_constraint_met",

        "optuna_objective",

        "runtime_minutes",

        "run_id",

        "reused_trial"

    ]].round(6)

)
