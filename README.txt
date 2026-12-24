# Cell 26 - Random Forest Hyperparameter Tuning
# Self-contained and independent of previous cells

import time
import mlflow
import pandas as pd

from mlflow.tracking import MlflowClient

from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

from ml_mscs_mrt_multi_horizon_tree_models import (
    MultiHorizonTreeConfig,
    RandomForestHyperparameters,
    train_multi_horizon_tree_model
)

client = MlflowClient()

total_start = time.time()

experiment_id = "1074067138973232"


# ============================================================
# 1. Recover original Random Forest baseline
# ============================================================

baseline_name = (
    "mrt_preliminary_random_forest_3m_unweighted"
)

matched_runs = client.search_runs(
    experiment_ids=[experiment_id],
    filter_string=(
        "attributes.status = 'FINISHED' "
        f"AND tags.`mlflow.runName` = '{baseline_name}'"
    )
)

assert len(matched_runs) == 1, (
    f"Expected one baseline run, found {len(matched_runs)}"
)

rf_baseline_run = matched_runs[0]

rf_baseline_run_id = rf_baseline_run.info.run_id

rf_baseline_params = rf_baseline_run.data.params

experiment_name = client.get_experiment(
    experiment_id
).name

assert rf_baseline_params["target_column"] == "target_churn_3m"

assert rf_baseline_params["class_weighting"] == "unweighted"

assert rf_baseline_params["smoke_test"].lower() == "false"

print("Original Random Forest baseline:", rf_baseline_run_id)


# ============================================================
# 2. Recover actual baseline hyperparameters
# ============================================================

rf_original_hp = mlflow.artifacts.load_dict(
    f"runs:/{rf_baseline_run_id}/model_hyperparameters.json"
)

print("\nOriginal Random Forest hyperparameters:")

print(rf_original_hp)

rf_hp_keys = [
    "num_trees",
    "max_depth",
    "max_bins",
    "min_instances_per_node",
    "feature_subset_strategy",
    "subsampling_rate",
    "random_seed"
]

rf_base_hp = {}

for key in rf_hp_keys:

    if key in rf_original_hp:

        rf_base_hp[key] = rf_original_hp[key]

    elif f"model_{key}" in rf_baseline_params:

        rf_base_hp[key] = rf_baseline_params[f"model_{key}"]

    else:

        raise ValueError(
            f"Missing original hyperparameter: {key}"
        )

# Ensure correct parameter types

for key in [
    "num_trees",
    "max_depth",
    "max_bins",
    "min_instances_per_node",
    "random_seed"
]:

    rf_base_hp[key] = int(rf_base_hp[key])

rf_base_hp["subsampling_rate"] = float(
    rf_base_hp["subsampling_rate"]
)

rf_base_hp["feature_subset_strategy"] = str(
    rf_base_hp["feature_subset_strategy"]
)


# ============================================================
# 3. Verify original dataset versions
# ============================================================

dataset_keys = [
    ("feature_source_table", "feature_source_version", 29),
    ("ground_truth_table", "ground_truth_table_version", 3),
    ("temporal_split_table", "temporal_split_table_version", 0)
]


def verify_rf_dataset_versions():

    for table_key, version_key, expected in dataset_keys:

        table_name = rf_baseline_params[table_key]

        original_version = int(
            rf_baseline_params[version_key]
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


verify_rf_dataset_versions()

print("Dataset version verification: PASSED")


# ============================================================
# 4. Define Random Forest tuning configurations
# ============================================================

rf_trials = [
    {
        "trial": "trial_01",
        **rf_base_hp,
        "num_trees": rf_base_hp["num_trees"] * 2
    },
    {
        "trial": "trial_02",
        **rf_base_hp,
        "max_depth": rf_base_hp["max_depth"] + 2
    },
    {
        "trial": "trial_03",
        **rf_base_hp,
        "min_instances_per_node": max(
            1,
            rf_base_hp["min_instances_per_node"] // 2
        )
    }
]

print("\nPlanned Random Forest trials:")

for trial in rf_trials:

    print(trial)

rf_tuning_results = []


# ============================================================
# 5. Execute tuning trials sequentially
# ============================================================

for trial in rf_trials:

    print("\n" + "=" * 70)
    print("Starting:", trial["trial"])
    print("Hyperparameters:", trial)
    print("=" * 70)

    verify_rf_dataset_versions()

    start_time = time.time()

    hyperparameters = {
        key: value
        for key, value in trial.items()
        if key != "trial"
    }

    config = MultiHorizonTreeConfig(

        algorithm="random_forest",

        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="unweighted",
            smoke_test=False,
            classification_threshold=0.5,
            mlflow_experiment_name=experiment_name,

            feature_table=rf_baseline_params[
                "feature_source_table"
            ],

            ground_truth_table=rf_baseline_params[
                "ground_truth_table"
            ],

            temporal_split_table=rf_baseline_params[
                "temporal_split_table"
            ]
        ),

        random_forest=RandomForestHyperparameters(
            **hyperparameters
        )
    )

    result = train_multi_horizon_tree_model(
        spark,
        config
    )

    run_id = result["run_id"]

    run_name = (
        f"mrt_tuning_random_forest_3m_unweighted_"
        f"{trial['trial']}"
    )

    # Tag completed tuning runs separately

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
        rf_baseline_run_id
    )

    completed_run = client.get_run(run_id)

    assert completed_run.info.status == "FINISHED"

    # Verify training dataset lineage

    for table_key, version_key, expected in dataset_keys:

        assert (
            completed_run.data.params[table_key]
            == rf_baseline_params[table_key]
        )

        assert (
            int(completed_run.data.params[version_key])
            == expected
        )

    metrics = completed_run.data.metrics

    elapsed_minutes = round(
        (time.time() - start_time) / 60,
        2
    )

    rf_tuning_results.append({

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


# ============================================================
# 6. Consolidate tuning results
# ============================================================

rf_tuning_df = pd.DataFrame(
    rf_tuning_results
)

print("\n" + "=" * 70)
print("RANDOM FOREST HYPERPARAMETER TUNING COMPLETED")
print("Completed trials:", len(rf_tuning_df))

print(
    "Total runtime (minutes):",
    round(
        (time.time() - total_start) / 60,
        2
    )
)

print("=" * 70)

display(
    rf_tuning_df.sort_values(
        "pr_auc",
        ascending=False
    ).reset_index(drop=True).round(6)
)
