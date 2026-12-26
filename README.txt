# CELL 72
# XGBOOST SAVED MODEL ARTIFACT VERIFICATION

import time
import mlflow
from mlflow.tracking import MlflowClient

start_time = time.time()

XGB_RUN_ID = "bbd61caa77594b79b520968abadf0b62"

XGB_ARTIFACT = "xgb_optuna_full_candidate"

XGB_MODEL_URI = (
    f"runs:/{XGB_RUN_ID}/{XGB_ARTIFACT}"
)

XGB_SELECTED_THRESHOLD = 0.93

client = MlflowClient()

print("=== XGBOOST SAVED MODEL VERIFICATION ===")

run = client.get_run(XGB_RUN_ID)

print("Run ID:", XGB_RUN_ID)
print("Run status:", run.info.status)
print("Model URI:", XGB_MODEL_URI)
print("Previously selected threshold:",
      XGB_SELECTED_THRESHOLD)

assert run.info.status == "FINISHED", (
    "XGBoost run is not completed"
)

print("\n=== SAVED TRAINING PARAMETERS ===")

for key, value in sorted(run.data.params.items()):
    print(f"{key}: {value}")

print("\n=== SAVED METRICS ===")

for key, value in sorted(run.data.metrics.items()):
    print(f"{key}: {value}")

print("\n=== ROOT ARTIFACT INVENTORY ===")

artifacts = client.list_artifacts(XGB_RUN_ID)

for artifact in artifacts:
    print(
        artifact.path,
        "| directory:", artifact.is_dir,
        "| size:", artifact.file_size
    )

artifact_paths = [a.path for a in artifacts]

assert XGB_ARTIFACT in artifact_paths, (
    "Expected XGBoost artifact not found. "
    "Review available artifacts."
)

print("\n=== MODEL ARTIFACT CONTENTS ===")

model_artifacts = client.list_artifacts(
    XGB_RUN_ID,
    XGB_ARTIFACT
)

for artifact in model_artifacts:
    print(
        artifact.path,
        "| directory:", artifact.is_dir,
        "| size:", artifact.file_size
    )

print("\n=== MODEL METADATA ===")

model_info = mlflow.models.get_model_info(
    XGB_MODEL_URI
)

print("Model flavours:")
print(model_info.flavors)

print("\nModel signature:")
print(model_info.signature)

print("\n=== RUNTIME VERIFICATION ===")

import xgboost as xgb
import pandas as pd
import numpy as np

print("XGBoost:", xgb.__version__)
print("MLflow:", mlflow.__version__)
print("Pandas:", pd.__version__)
print("NumPy:", np.__version__)
print("Spark:", spark.version)

print("\n" + "=" * 65)
print("XGBOOST ARTIFACT VERIFICATION COMPLETED")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")
print("Threshold retuning performed: No")
print("TEST evaluated: No")
print("Reserved QA dataset accessed: No")
print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
