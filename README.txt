# Cell 30 - Logistic Regression Hyperparameter Tuning
# Self-contained and restart-safe

import time
import math
import inspect
import importlib
import mlflow
import mlflow.spark
import pandas as pd

from mlflow.tracking import MlflowClient

import ml_mscs_mrt_baseline_model as lr_module

total_start = time.time()

client = MlflowClient()

experiment_id = "1074067138973232"


# ============================================================
# 1. Reload updated Logistic Regression module
# ============================================================

importlib.invalidate_caches()

lr_module = importlib.reload(lr_module)

config_signature = inspect.signature(
    lr_module.MultiHorizonBaselineConfig
)

for field in [
    "reg_param",
    "elastic_net_param",
    "max_iter",
    "mlflow_run_name"
]:

    assert field in config_signature.parameters, (
        f"Missing configuration field: {field}"
    )

print("Updated LR module verification: PASSED")


# ============================================================
# 2. Recover original Logistic Regression baseline
# ============================================================

baseline_name = (
    "mrt_preliminary_baseline_logreg_3m_unweighted"
)

matched_runs = client.search_runs(
    experiment_ids=[experiment_id],
    filter_string=(
        "attributes.status = 'FINISHED' "
        f"AND tags.`mlflow.runName` = '{baseline_name}'"
    )
)

assert len(matched_runs) == 1

lr_baseline_run = matched_runs[0]

lr_baseline_run_id = lr_baseline_run.info.run_id

baseline_params = lr_baseline_run.data.params

experiment_name = client.get_experiment(
    experiment_id
).name

assert baseline_params["target_column"] == "target_churn_3m"

assert baseline_params["class_weighting"] == "unweighted"

assert baseline_params["smoke_test"].lower() == "false"

print("\nOriginal LR baseline:", lr_baseline_run_id)


# ============================================================
# 3. Verify original dataset versions
# ============================================================

dataset_keys = [
    ("feature_source_table", "feature_source_version", 29),
    ("ground_truth_table", "ground_truth_table_version", 3),
    ("temporal_split_table", "temporal_split_table_version", 0)
]


def verify_lr_dataset_versions():

    for table_key, version_key, expected in dataset_keys:

        table_name = baseline_params[table_key]

        original_version = int(
            baseline_params[version_key]
        )

        current_version = spark.sql(
            f"DESCRIBE HISTORY {table_name} LIMIT 1"
        ).first()["version"]

        print(
            f"{table_key}: "
            f"Expected={expected}, "
            f"Original={original_version}, "
            f"Current={current_version}"
        )

        assert original_version == expected

        assert current_version == original_version, (
            f"Dataset version mismatch: {table_name}"
        )


verify_lr_dataset_versions()

print("Dataset version verification: PASSED")


# ============================================================
# 4. Define tuning configurations
# ============================================================

lr_trials = [
    {
        "trial": "trial_01",
        "reg_param": 0.001,
        "elastic_net_param": 0.0,
        "max_iter": 100
    },
    {
        "trial": "trial_02",
        "reg_param": 0.001,
        "elastic_net_param": 0.5,
        "max_iter": 100
    }
]

lr_tuning_results = []


# ============================================================
# 5. Execute full-volume tuning sequentially
# ============================================================

for trial in lr_trials:

    print("\n" + "=" * 70)

    print("Starting:", trial["trial"])

    print("Hyperparameters:", trial)

    print("=" * 70)

    start_time = time.time()

    run_name = (
        f"mrt_tuning_baseline_logreg_3m_unweighted_"
        f"{trial['trial']}"
    )

    # Recover completed trial if cell is rerun

    existing_runs = client.search_runs(
        experiment_ids=[experiment_id],
        filter_string=(
            f"tags.`mlflow.runName` = '{run_name}'"
        )
    )

    finished_runs = [
        run for run in existing_runs
        if run.info.status == "FINISHED"
    ]

    active_runs = [
        run for run in existing_runs
        if run.info.status in ["RUNNING", "SCHEDULED"]
    ]

    assert len(active_runs) == 0, (
        f"Trial already active: {run_name}"
    )

    assert len(finished_runs) <= 1, (
        f"Multiple completed runs found: {run_name}"
    )

    reused_run = len(finished_runs) == 1

    if reused_run:

        completed_run = finished_runs[0]

        run_id = completed_run.info.run_id

        print("Reusing completed trial:", run_id)

    else:

        verify_lr_dataset_versions()

        config = lr_module.MultiHorizonBaselineConfig(

            horizon_months=3,

            class_weighting="unweighted",

            smoke_test=False,

            classification_threshold=0.5,

            mlflow_experiment_name=experiment_name,

            mlflow_run_name=run_name,

            feature_table=baseline_params[
                "feature_source_table"
            ],

            ground_truth_table=baseline_params[
                "ground_truth_table"
            ],

            temporal_split_table=baseline_params[
                "temporal_split_table"
            ],

            reg_param=trial["reg_param"],

            elastic_net_param=trial["elastic_net_param"],

            max_iter=trial["max_iter"]
        )

        result = (
            lr_module
            .train_multi_horizon_baseline_logistic_regression(
                spark,
                config
            )
        )

        run_id = result["run_id"]

        completed_run = client.get_run(run_id)


    # ========================================================
    # 6. Verify completed experiment
    # ========================================================

    assert completed_run.info.status == "FINISHED"

    params = completed_run.data.params

    metrics = completed_run.data.metrics

    assert params["smoke_test"].lower() == "false"

    assert params["class_weighting"] == "unweighted"

    assert params["target_column"] == "target_churn_3m"

    assert math.isclose(
        float(params["reg_param"]),
        trial["reg_param"]
    )

    assert math.isclose(
        float(params["elastic_net_param"]),
        trial["elastic_net_param"]
    )

    assert int(params["max_iter"]) == trial["max_iter"]

    for table_key, version_key, expected in dataset_keys:

        assert (
            params[table_key]
            == baseline_params[table_key]
        )

        assert int(params[version_key]) == expected

    assert int(metrics["validation_row_count"]) == 1750292

    assert int(metrics["validation_positive_count"]) == 67610

    print("Experiment verification: PASSED")


    # ========================================================
    # 7. Verify saved model
    # ========================================================

    loaded_model = mlflow.spark.load_model(
        f"runs:/{run_id}/pipeline_model"
    )

    lr_model = loaded_model.stages[-1]

    assert math.isclose(
        lr_model.getRegParam(),
        trial["reg_param"]
    )

    assert math.isclose(
        lr_model.getElasticNetParam(),
        trial["elastic_net_param"]
    )

    assert (
        lr_model.getMaxIter()
        == trial["max_iter"]
    )

    print("Saved model verification: PASSED")

    del lr_model
    del loaded_model


    # ========================================================
    # 8. Tag tuning experiment
    # ========================================================

    existing_baseline_id = completed_run.data.tags.get(
        "baseline_run_id"
    )

    assert existing_baseline_id in [
        None,
        lr_baseline_run_id
    ]

    client.set_tag(
        run_id,
        "experiment_stage",
        "hyperparameter_tuning"
    )

    client.set_tag(
        run_id,
        "baseline_run_id",
        lr_baseline_run_id
    )

    elapsed_minutes = round(
        (time.time() - start_time) / 60,
        2
    )

    original_runtime = round(
        (
            completed_run.info.end_time
            - completed_run.info.start_time
        ) / 60000,
        2
    )


    # ========================================================
    # 9. Collect trial results
    # ========================================================

    lr_tuning_results.append({

        **trial,

        "run_id": run_id,

        "roc_auc": metrics.get("roc_auc"),
        "pr_auc": metrics.get("pr_auc"),
        "accuracy": metrics.get("accuracy"),
        "precision": metrics.get("precision"),
        "recall": metrics.get("recall"),
        "f1": metrics.get("f1"),

        "tp": metrics.get("confusion_tp"),
        "tn": metrics.get("confusion_tn"),
        "fp": metrics.get("confusion_fp"),
        "fn": metrics.get("confusion_fn"),

        "runtime_minutes": original_runtime,

        "reused_run": reused_run
    })

    print("\nCompleted:", run_name)

    print("Run ID:", run_id)

    print("Elapsed minutes:", elapsed_minutes)

    print("Metrics:", metrics)


# ============================================================
# 10. Display consolidated tuning results
# ============================================================

lr_tuning_df = pd.DataFrame(
    lr_tuning_results
)

assert len(lr_tuning_df) == 2

print("\n" + "=" * 70)

print("LOGISTIC REGRESSION HYPERPARAMETER TUNING COMPLETED")

print("Completed trials:", len(lr_tuning_df))

print(
    "Total execution time (minutes):",
    round(
        (time.time() - total_start) / 60,
        2
    )
)

print("=" * 70)

display(
    lr_tuning_df.sort_values(
        "pr_auc",
        ascending=False
    ).reset_index(drop=True).round(6)
)
