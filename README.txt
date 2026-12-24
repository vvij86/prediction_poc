# Cell 23 - XGBoost Hyperparameter Tuning

import time
import pandas as pd

from mlflow.tracking import MlflowClient

from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

from ml_mscs_mrt_multi_horizon_tree_models import (
    MultiHorizonTreeConfig,
    XGBoostHyperparameters,
    train_multi_horizon_tree_model
)

client = MlflowClient()


# 1. Retrieve original balanced XGBoost run

xgb_baseline_run_id = comparison_3m.loc[
    (comparison_3m["algorithm"] == "XGBoost")
    & (comparison_3m["class_weighting"] == "balanced"),
    "run_id"
].iloc[0]

baseline_run = client.get_run(xgb_baseline_run_id)

baseline_params = baseline_run.data.params

experiment_name = client.get_experiment(
    baseline_run.info.experiment_id
).name


# 2. Verify original dataset versions

dataset_keys = [
    ("feature_source_table", "feature_source_version"),
    ("ground_truth_table", "ground_truth_table_version"),
    ("temporal_split_table", "temporal_split_table_version")
]


def verify_dataset_versions(params):

    for table_key, version_key in dataset_keys:

        table_name = params[table_key]

        expected_version = int(params[version_key])

        current_version = spark.sql(
            f"DESCRIBE HISTORY {table_name} LIMIT 1"
        ).first()["version"]

        print(
            f"{table_key}: "
            f"Expected={expected_version}, "
            f"Current={current_version}"
        )

        assert current_version == expected_version, (
            f"Dataset version mismatch: {table_name}. "
            f"Expected {expected_version}, "
            f"Found {current_version}"
        )


verify_dataset_versions(baseline_params)

print("Dataset versions verified successfully")


# 3. Define XGBoost tuning configurations

xgb_trials = [
    {
        "trial": "trial_01",
        "max_depth": 4,
        "n_estimators": 100,
        "learning_rate": 0.1
    },
    {
        "trial": "trial_02",
        "max_depth": 6,
        "n_estimators": 200,
        "learning_rate": 0.05
    },
    {
        "trial": "trial_03",
        "max_depth": 7,
        "n_estimators": 100,
        "learning_rate": 0.1
    }
]

xgb_tuning_results = []


# 4. Execute tuning trials sequentially

for trial in xgb_trials:

    print("\n" + "=" * 70)
    print("Starting:", trial["trial"])
    print("Hyperparameters:", trial)
    print("=" * 70)

    verify_dataset_versions(baseline_params)

    start_time = time.time()

    config = MultiHorizonTreeConfig(

        algorithm="xgboost",

        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="balanced",
            smoke_test=False,
            classification_threshold=0.5,
            mlflow_experiment_name=experiment_name,
            feature_table=baseline_params["feature_source_table"],
            ground_truth_table=baseline_params["ground_truth_table"],
            temporal_split_table=baseline_params["temporal_split_table"]
        ),

        xgboost=XGBoostHyperparameters(
            max_depth=trial["max_depth"],
            n_estimators=trial["n_estimators"],
            learning_rate=trial["learning_rate"],
            subsample=0.8,
            colsample_bytree=0.8,
            tree_method="hist",
            random_state=42,
            num_workers=8
        )
    )

    # Train model

    result = train_multi_horizon_tree_model(
        spark,
        config
    )

    run_id = result["run_id"]

    run_name = (
        f"mrt_tuning_xgboost_3m_balanced_"
        f"{trial['trial']}"
    )

    # Identify tuning runs separately in MLflow

    client.set_tag(
        run_id,
        "mlflow.runName",
        run_name
    )

    client.set_tag(
        run_id,
        "experiment_stage",
        "hyperparameter_tuning"
    )

    client.set_tag(
        run_id,
        "baseline_run_id",
        xgb_baseline_run_id
    )

    # Retrieve completed run

    completed_run = client.get_run(run_id)

    # Verify datasets used during training

    for table_key, version_key in dataset_keys:

        assert (
            completed_run.data.params[table_key]
            == baseline_params[table_key]
        ), f"Training dataset mismatch: {table_key}"

        assert (
            completed_run.data.params[version_key]
            == baseline_params[version_key]
        ), f"Training dataset version mismatch: {table_key}"

    metrics = completed_run.data.metrics

    elapsed_minutes = round(
        (time.time() - start_time) / 60,
        2
    )

    # Collect tuning results

    xgb_tuning_results.append({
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
        "runtime_minutes": elapsed_minutes
    })

    print("\nCompleted:", run_name)
    print("Run ID:", run_id)
    print("Runtime (minutes):", elapsed_minutes)
    print("Metrics:", metrics)


# 5. Display consolidated tuning results

xgb_tuning_df = pd.DataFrame(xgb_tuning_results)

print("\n" + "=" * 70)
print("XGBOOST HYPERPARAMETER TUNING COMPLETED")
print("Total completed trials:", len(xgb_tuning_df))
print("=" * 70)

display(
    xgb_tuning_df.sort_values(
        "pr_auc",
        ascending=False
    ).reset_index(drop=True).round(6)
)
