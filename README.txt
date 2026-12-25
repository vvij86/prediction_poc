# ============================================================
# CELL 42 - XGBOOST ADVANCED TUNING PRECHECK
# Inspect previous Optuna candidates
# No training / scoring / registration
# ============================================================

import time
import mlflow
import xgboost
import optuna
import yaml

from mlflow.tracking import MlflowClient

start_time = time.time()

client = MlflowClient()

XGB_CANDIDATES = {

    "sample25_candidate": {
        "run_id": "35579d5891664fada332bedac06f828f",
        "artifact": "xgb_optuna_sample25_candidate"
    },

    "full_candidate": {
        "run_id": "bbd61caa77594b79b520968abadf0b62",
        "artifact": "xgb_optuna_full_candidate"
    }
}

print("=" * 70)
print("XGBOOST ADVANCED TUNING PRECHECK")
print("=" * 70)

print("\n=== RUNTIME VERSIONS ===")

print("Spark:", spark.version)
print("MLflow:", mlflow.__version__)
print("XGBoost:", xgboost.__version__)
print("Optuna:", optuna.__version__)


# ============================================================
# 1. Previous XGBoost candidate inspection
# ============================================================

for candidate_name, config in XGB_CANDIDATES.items():

    print("\n" + "=" * 70)

    print("CANDIDATE:", candidate_name)

    print("=" * 70)

    run_id = config["run_id"]

    run = client.get_run(run_id)

    print("Run ID:", run_id)
    print("Run name:", run.data.tags.get("mlflow.runName"))
    print("Experiment ID:", run.info.experiment_id)
    print("Run status:", run.info.status)

    assert run.info.status == "FINISHED"

    print("\n=== LOGGED PARAMETERS ===")

    for key, value in sorted(run.data.params.items()):

        print(f"{key}: {value}")

    print("\n=== LOGGED METRICS ===")

    for key, value in sorted(run.data.metrics.items()):

        print(f"{key}: {value}")

    print("\n=== ROOT ARTIFACTS ===")

    for artifact in client.list_artifacts(run_id):

        print(
            artifact.path,
            "| Directory:", artifact.is_dir
        )

    print("\n=== SAVED MODEL METADATA ===")

    model_uri = (
        f"runs:/{run_id}/{config['artifact']}"
    )

    print("Model URI:", model_uri)

    metadata_path = client.download_artifacts(
        run_id,
        f"{config['artifact']}/MLmodel"
    )

    with open(metadata_path, "r") as file:

        metadata = yaml.safe_load(file)

    print("Model flavors:", list(
        metadata.get("flavors", {}).keys()
    ))

    print("Model signature:")

    print(metadata.get("signature"))

    print("\nSaved model metadata verification: PASSED")


# ============================================================
# 2. Current dataset version verification
# ============================================================

print("\n=== DATASET VERSION VERIFICATION ===")

schema = "mer_wealth_dev.mer_wealth_mra_mlops"

expected_versions = {

    f"{schema}.member_retention_features_v2": 31,

    f"{schema}.member_retention_ground_truth_1m_2m_3m": 3,

    f"{schema}.member_retention_temporal_split_assignment_1m_2m_3m": 0
}

for table_name, expected in expected_versions.items():

    current = int(

        spark.sql(
            f"DESCRIBE HISTORY {table_name} LIMIT 1"
        )

        .select("version")

        .first()["version"]
    )

    print(
        table_name,
        "| Expected:", expected,
        "| Current:", current
    )

    assert current == expected, (
        f"Unexpected dataset version: {table_name}"
    )

print("Current dataset verification: PASSED")


# ============================================================
# 3. Proposed round-2 objectives
# ============================================================

print("\n=== ADVANCED TUNING OBJECTIVES ===")

print("Prediction horizon: 3 months")

print("Primary objective: F2")

print("Target recall: 0.70")

print("Minimum desired precision: 0.60")

print("Target F2: 0.67")

print("Target PR-AUC: 0.60")

print("Secondary objective: Minimize false negatives")

print("TEST and QA data: Excluded")

print("Model registration: Disabled")

print("Proposed tuning duration: 60-120 minutes")

print("\n" + "=" * 70)

print("XGBOOST ADVANCED TUNING PRECHECK COMPLETED")

print("=" * 70)

print("Models trained: 0")
print("Models registered: 0")

print(
    "Runtime (seconds):",
    round(time.time() - start_time, 2)
)
