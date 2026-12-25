# ============================================================
# CELL 38 - RANDOM FOREST OPTUNA SMOKE TEST
# 3-month prediction horizon
# Feature version: 31
# Self-contained / cluster restart safe
# ============================================================

import time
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

EXPERIMENT_ID = "1074067138973232"

KEY_COLUMNS = ["account_id", "as_of_date"]

TARGET_COLUMN = "target_churn_3m"

LABEL_COLUMN = "_rf_optuna_label"

WEIGHT_COLUMN = "_rf_optuna_weight"

SAMPLE_FRACTION = 0.01

MIN_PRECISION = 0.60

SEED = 42

client = MlflowClient()

print("=" * 70)
print("RANDOM FOREST OPTUNA SMOKE TEST")
print("=" * 70)

# ============================================================
# 1. Retrieve original Random Forest baseline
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

baseline_params = baseline_run.data.params

baseline_run_id = baseline_run.info.run_id

print("Original RF run ID:", baseline_run_id)

# ============================================================
# 2. Verify current dataset versions
# ============================================================

dataset_specs = [

    (
        "features",
        "feature_source_table",
        31
    ),

    (
        "ground_truth",
        "ground_truth_table",
        3
    ),

    (
        "temporal_split",
        "temporal_split_table",
        0
    )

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

features = spark.read.table(
    baseline_params["feature_source_table"]
)

ground_truth = spark.read.table(
    baseline_params["ground_truth_table"]
)

temporal_split = spark.read.table(
    baseline_params["temporal_split_table"]
)

# ============================================================
# 3. Resolve temporal split configuration
# ============================================================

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

# ============================================================
# 4. Create deterministic representative samples
# ============================================================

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

print("\nRepresentative 1% samples constructed")

# ============================================================
# 5. Load original Random Forest preprocessing pipeline
# ============================================================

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

print("\n=== REUSED PREPROCESSING STAGES ===")

for stage in preprocessor.stages:

    print(type(stage).__name__)

# ============================================================
# 6. Prepare Spark feature vectors
# ============================================================


def prepare_features(raw_df):

    labels = raw_df.select(

        *KEY_COLUMNS,

        LABEL_COLUMN

    )

    transformed = preprocessor.transform(

        raw_df.drop(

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


train_prepared = prepare_features(
    train_sample
).persist(StorageLevel.MEMORY_AND_DISK)

validation_prepared = prepare_features(
    validation_sample
).persist(StorageLevel.MEMORY_AND_DISK)

# ============================================================
# 7. Verify sample population and feature dimensions
# ============================================================


def verify_sample(df, split_name):

    stats = df.agg(

        F.count("*").alias("rows"),

        F.countDistinct(
            *KEY_COLUMNS
        ).alias("distinct_keys"),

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

        ).alias("negative"),

        F.min(

            F.size(
                vector_to_array(
                    F.col(FEATURE_COLUMN)
                )
            )

        ).alias("min_dimension"),

        F.max(

            F.size(
                vector_to_array(
                    F.col(FEATURE_COLUMN)
                )
            )

        ).alias("max_dimension")

    ).first().asDict()

    assert stats["rows"] == stats["distinct_keys"]

    assert stats["positive"] > 0

    assert stats["negative"] > 0

    assert (

        stats["positive"] + stats["negative"]

        == stats["rows"]

    )

    assert stats["min_dimension"] == 546

    assert stats["max_dimension"] == 546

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

    print("Feature dimension: 546")

    return stats


# ============================================================
# 8. Prepare and execute smoke test
# ============================================================

smoke_results = []

try:

    train_stats = verify_sample(
        train_prepared,
        "TRAIN SAMPLE"
    )

    validation_stats = verify_sample(
        validation_prepared,
        "VALIDATION SAMPLE"
    )

    # Confirm samples remain close to natural prevalence.

    assert abs(

        train_stats["positive"] / train_stats["rows"]

        - 211074 / 8298008

    ) < 0.01

    assert abs(

        validation_stats["positive"] / validation_stats["rows"]

        - 67610 / 1750292

    ) < 0.01

    # Balanced weights derived from TRAIN sample only.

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

    print("\nPositive class weight:", positive_weight)

    print("Negative class weight:", negative_weight)

    thresholds = [

        0.001, 0.005, 0.01, 0.02, 0.03,

        0.04, 0.05, 0.075, 0.10, 0.15,

        0.20, 0.25, 0.30, 0.35, 0.40,

        0.45, 0.50, 0.55, 0.60, 0.65,

        0.70, 0.75, 0.80, 0.85, 0.90,

        0.95, 0.99

    ]

    # ========================================================
    # 9. Define Optuna objective
    # ========================================================

    def objective(trial):

        trial_start = time.time()

        num_trees = trial.suggest_int(
            "num_trees", 10, 20, step=10
        )

        max_depth = trial.suggest_int(
            "max_depth", 4, 5
        )

        min_instances = trial.suggest_int(
            "min_instances_per_node", 20, 50
        )

        estimator = RandomForestClassifier(

            featuresCol=FEATURE_COLUMN,

            labelCol=LABEL_COLUMN,

            weightCol=WEIGHT_COLUMN,

            numTrees=num_trees,

            maxDepth=max_depth,

            maxBins=64,

            minInstancesPerNode=min_instances,

            featureSubsetStrategy="sqrt",

            subsamplingRate=0.8,

            seed=SEED

        )

        print("\nTraining Optuna smoke trial:", trial.number)

        rf_model = estimator.fit(weighted_train)

        assert rf_model.numFeatures == 546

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

            .persist(StorageLevel.MEMORY_AND_DISK)

        )

        try:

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

            assert result["rows"] == validation_stats["rows"]

            assert result["invalid_scores"] == 0

            threshold_rows = []

            for i, threshold in enumerate(thresholds):

                tp = int(result[f"tp_{i}"])

                fp = int(result[f"fp_{i}"])

                fn = int(validation_stats["positive"]) - tp

                precision = (

                    tp / (tp + fp)

                    if (tp + fp) > 0

                    else 0.0

                )

                recall = tp / validation_stats["positive"]

                f2 = (

                    5 * tp / (5 * tp + fp + 4 * fn)

                    if (5 * tp + fp + 4 * fn) > 0

                    else 0.0

                )

                threshold_rows.append({

                    "threshold": threshold,

                    "precision": precision,

                    "recall": recall,

                    "f2": f2,

                    "tp": tp,

                    "fp": fp,

                    "fn": fn

                })

            threshold_df = pd.DataFrame(threshold_rows)

            eligible = threshold_df[

                threshold_df["precision"] >= MIN_PRECISION

            ]

            constraint_met = not eligible.empty

            selection_df = (

                eligible

                if constraint_met

                else threshold_df

            )

            best = (

                selection_df

                .sort_values(

                    ["f2", "recall", "precision"],

                    ascending=False

                )

                .iloc[0]

                .to_dict()

            )

            # Infeasible trials do not receive a positive
            # constrained optimization objective.

            objective_value = (

                float(best["f2"])

                if constraint_met

                else 0.0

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

        # ====================================================
        # 10. Save smoke model and metrics in MLflow
        # ====================================================

        combined_pipeline = PipelineModel(

            stages=[

                *preprocessor.stages,

                rf_model

            ]

        )

        assert mlflow.active_run() is None, (
            "An MLflow run is already active"
        )

        with mlflow.start_run(

            experiment_id=EXPERIMENT_ID,

            run_name="mrt_rf_optuna_3m_smoke"

        ) as active_run:

            mlflow.set_tags({

                "algorithm": "random_forest",

                "experiment_stage": "optuna_smoke",

                "smoke_test": "true",

                "do_not_register_champion": "true",

                "baseline_run_id": baseline_run_id

            })

            mlflow.log_params({

                **trial.params,

                "prediction_horizon": "3_month",

                "sample_fraction": SAMPLE_FRACTION,

                "class_weighting": "balanced",

                "feature_source_table":
                    baseline_params["feature_source_table"],

                "feature_source_version": 31,

                "ground_truth_table":
                    baseline_params["ground_truth_table"],

                "ground_truth_table_version": 3,

                "temporal_split_table":
                    baseline_params["temporal_split_table"],

                "temporal_split_table_version": 0,

                "feature_dimension": 546,

                "min_precision_target": MIN_PRECISION,

                "precision_constraint_met": constraint_met,

                "train_sample_rows": train_stats["rows"],

                "validation_sample_rows":
                    validation_stats["rows"],

                "preprocessing_reused": True,

                "positive_class_weight": positive_weight,

                "negative_class_weight": negative_weight

            })

            mlflow.log_metrics({

                "pr_auc": float(pr_auc),

                "roc_auc": float(roc_auc),

                "f2": float(best["f2"]),

                "precision": float(best["precision"]),

                "recall": float(best["recall"]),

                "best_threshold": float(best["threshold"]),

                "confusion_tp": float(best["tp"]),

                "confusion_fp": float(best["fp"]),

                "confusion_fn": float(best["fn"]),

                "optuna_objective": objective_value

            })

            verify_versions()

            model_info = mlflow.spark.log_model(

                combined_pipeline,

                artifact_path="rf_optuna_smoke_pipeline",

                pip_requirements=[

                    "pyspark==4.1.0",

                    f"mlflow=={mlflow.__version__}"

                ]

            )

            smoke_run_id = active_run.info.run_id

            model_uri = model_info.model_uri

            # =================================================
            # 11. Reload saved pipeline and verify predictions
            # =================================================

            reloaded_pipeline = mlflow.spark.load_model(

                model_uri

            )

            check_raw = (

                validation_sample

                .drop(

                    LABEL_COLUMN,

                    "_evaluation_split"

                )

                .orderBy(*KEY_COLUMNS)

                .limit(32)

            )

            original_scores = combined_pipeline.transform(

                check_raw

            ).select(

                *KEY_COLUMNS,

                vector_to_array(
                    F.col("probability")
                )[1].alias("original_score")

            )

            reloaded_scores = reloaded_pipeline.transform(

                check_raw

            ).select(

                *KEY_COLUMNS,

                vector_to_array(
                    F.col("probability")
                )[1].alias("reloaded_score")

            )

            verification = original_scores.join(

                reloaded_scores,

                KEY_COLUMNS,

                "inner"

            ).agg(

                F.count("*").alias("rows"),

                F.max(

                    F.abs(

                        F.col("original_score")

                        - F.col("reloaded_score")

                    )

                ).alias("max_difference")

            ).first()

            assert verification["rows"] == 32

            assert verification["max_difference"] <= 1e-6

            mlflow.set_tag(

                "saved_model_verified",

                "true"

            )

            mlflow.log_metric(

                "saved_model_max_score_difference",

                float(verification["max_difference"])

            )

            verify_versions()

            print("Saved model verification: PASSED")

            print("Smoke run ID:", smoke_run_id)

            print("Model URI:", model_uri)

        trial.set_user_attr(

            "mlflow_run_id",

            smoke_run_id

        )

        trial.set_user_attr(

            "precision_constraint_met",

            constraint_met

        )

        trial.set_user_attr("pr_auc", float(pr_auc))

        trial.set_user_attr("recall", float(best["recall"]))

        smoke_results.append({

            **trial.params,

            **best,

            "pr_auc": pr_auc,

            "roc_auc": roc_auc,

            "precision_constraint_met": constraint_met,

            "objective_value": objective_value,

            "run_id": smoke_run_id,

            "model_uri": model_uri,

            "runtime_minutes":

                (time.time() - trial_start) / 60

        })

        return objective_value

    # ========================================================
    # 12. Run one sequential Optuna smoke trial
    # ========================================================

    study = optuna.create_study(

        direction="maximize",

        sampler=optuna.samplers.TPESampler(
            seed=SEED
        )

    )

    study.enqueue_trial({

        "num_trees": 10,

        "max_depth": 4,

        "min_instances_per_node": 20

    })

    study.optimize(

        objective,

        n_trials=1,

        n_jobs=1

    )

    assert len(smoke_results) == 1

    assert (

        study.trials[0].state

        == optuna.trial.TrialState.COMPLETE

    )

    rf_optuna_smoke_df = pd.DataFrame(smoke_results)

    print("\n" + "=" * 70)

    print("RANDOM FOREST OPTUNA SMOKE TEST PASSED")

    print("=" * 70)

    print("Completed Optuna trials:", len(smoke_results))

    print("Feature source version: 31")

    print("Training sample fraction:", SAMPLE_FRACTION)

    print("Models registered: 0")

    print(

        "Total runtime (minutes):",

        round(
            (time.time() - start_time) / 60,
            2
        )

    )

    display(
        rf_optuna_smoke_df.round(6)
    )

finally:

    train_prepared.unpersist()

    validation_prepared.unpersist()
