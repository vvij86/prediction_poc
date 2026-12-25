# CELL 60 - RF WEIGHT CONFIGURATION AUDIT

import mlflow
from mlflow.tracking import MlflowClient

RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

client = MlflowClient()
original_run = client.get_run(RUN_ID)

print("=== SAVED MODEL WEIGHT CONFIGURATION ===")

if rf_model.hasParam("weightCol"):
    weight_param = rf_model.getParam("weightCol")

    print(
        "Weight parameter explicitly set:",
        rf_model.isSet(weight_param)
    )

    if rf_model.isDefined(weight_param):
        print(
            "Weight column:",
            rf_model.getOrDefault(weight_param)
        )

print("\n=== MLFLOW WEIGHT AND CLASS PARAMETERS ===")

keywords = [
    "weight",
    "balance",
    "positive",
    "negative",
    "ratio",
    "sampling"
]

for key, value in sorted(
    original_run.data.params.items()
):
    if any(k in key.lower() for k in keywords):
        print(f"{key}: {value}")

print("\n=== ALL LOGGED TRAINING PARAMETERS ===")

for key, value in sorted(
    original_run.data.params.items()
):
    print(f"{key}: {value}")

print("\n=== AVAILABLE RUN ARTIFACTS ===")

for artifact in client.list_artifacts(RUN_ID):
    print(artifact.path)

print("\nWeight configuration audit completed.")
print("Models trained: 0")
print("Tables modified: 0")
