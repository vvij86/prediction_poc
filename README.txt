# Cell 29 - Logistic Regression Tuning Smoke Test
# Self-contained

import time
import math
import inspect
import importlib
import mlflow
import mlflow.spark

from mlflow.tracking import MlflowClient

import ml_mscs_mrt_baseline_model as lr_module

start_time = time.time()

client = MlflowClient()

experiment_id = "1074067138973232"


# ============================================================
# 1. Reload updated Python module
# ============================================================

importlib.invalidate_caches()

lr_module = importlib.reload(lr_module)

print("Module path:", lr_module.__file__)

config_signature = inspect.signature(
    lr_module.MultiHorizonBaselineConfig
)

print("\nUpdated configuration:")

print(config_signature)

required_fields = [
    "reg_param",
    "elastic_net_param",
    "max_iter",
    "mlflow_run_name"
]

for field in required_fields:

    assert field in config_signature.parameters, (
        f"Updated configuration field missing: {field}"
    )

print("Updated module verification: PASSED")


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

print("\nOriginal LR baseline:", lr_baseline_run_id)


# ============================================================
# 3. Verify dataset versions
# ============================================================

dataset_keys = [
    ("feature_source_table", "feature_source_version", 29),
    ("ground_truth_table", "ground_truth_table_version", 3),
    ("temporal_split_table", "temporal_split_table_version", 0)
]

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
        f"Original={original_version}, "
        f"Current={current_version}"
    )

    assert original_version == expected

    assert current_version == original_version

print("Dataset versions verified successfully")


# ============================================================
# 4. Configure Logistic Regression smoke test
# ============================================================

config = lr_module.MultiHorizonBaselineConfig(

    horizon_months=3,

    class_weighting="unweighted",

    smoke_test=True,

    smoke_rows_per_class=1000,

    classification_threshold=0.5,

    mlflow_experiment_name=experiment_name,

    mlflow_run_name=(
        "mrt_tuning_baseline_logreg_3m_unweighted_trial_02"
    ),

    feature_table=baseline_params[
        "feature_source_table"
    ],

    ground_truth_table=baseline_params[
        "ground_truth_table"
    ],

    temporal_split_table=baseline_params[
        "temporal_split_table"
    ],

    reg_param=0.001,

    elastic_net_param=0.5,

    max_iter=100
)

print("\nStarting Logistic Regression smoke test")

print("Regularization:", config.reg_param)

print("Elastic Net:", config.elastic_net_param)

print("Max iterations:", config.max_iter)


# ============================================================
# 5. Execute smoke test
# ============================================================

result = (
    lr_module
    .train_multi_horizon_baseline_logistic_regression(
        spark,
        config
    )
)

run_id = result["run_id"]

completed_run = client.get_run(run_id)

assert completed_run.info.status == "FINISHED"

params = completed_run.data.params

metrics = completed_run.data.metrics


# ============================================================
# 6. Verify actual logged hyperparameters
# ============================================================

assert math.isclose(
    float(params["reg_param"]),
    0.001
)

assert math.isclose(
    float(params["elastic_net_param"]),
    0.5
)

assert int(params["max_iter"]) == 100

assert params["smoke_test"].lower() == "true"

for table_key, version_key, expected in dataset_keys:

    assert params[table_key] == baseline_params[table_key]

    assert int(params[version_key]) == expected

print("\nLogged hyperparameter verification: PASSED")


# ============================================================
# 7. Verify saved model hyperparameters
# ============================================================

loaded_model = mlflow.spark.load_model(
    f"runs:/{run_id}/pipeline_model"
)

lr_model = loaded_model.stages[-1]

assert math.isclose(
    lr_model.getRegParam(),
    0.001
)

assert math.isclose(
    lr_model.getElasticNetParam(),
    0.5
)

assert lr_model.getMaxIter() == 100

print("Saved model verification: PASSED")


# ============================================================
# 8. Display smoke test results
# ============================================================

print("\n" + "=" * 70)

print("LOGISTIC REGRESSION TUNING SMOKE TEST PASSED")

print("=" * 70)

print("Run ID:", run_id)

print("Reg Param:", params["reg_param"])

print("Elastic Net Param:", params["elastic_net_param"])

print("Max Iter:", params["max_iter"])

print("ROC-AUC:", metrics.get("roc_auc"))

print("PR-AUC:", metrics.get("pr_auc"))

print("Accuracy:", metrics.get("accuracy"))

print("Precision:", metrics.get("precision"))

print("Recall:", metrics.get("recall"))

print("F1:", metrics.get("f1"))

print(
    "Total runtime (minutes):",
    round(
        (time.time() - start_time) / 60,
        2
    )
)
