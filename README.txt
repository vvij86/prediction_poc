import sys
import runpy
import importlib
from pathlib import Path
from importlib.metadata import version

print("=== BATCH JOB RUNTIME VERIFICATION ===")

# Verify required dependencies
for module_name in [
    "databricks.sdk.config",
    "pydantic",
    "google.protobuf",
    "mlflow",
    "xgboost"
]:
    importlib.import_module(module_name)
    print(f"{module_name}: AVAILABLE")

print("Databricks SDK:", version("databricks-sdk"))
print("Pydantic:", version("pydantic"))
print("Protobuf:", version("protobuf"))
print("MLflow:", version("mlflow"))
print("XGBoost:", version("xgboost"))

# Existing batch execution script
script_path = Path(
    "/Workspace/Shared/"
    "vijay.vignesh@marsh.com/"
    ".bundle/member_retention/dev/files/notebook/"
    "05_ml_mscs_mrt_batch_execution.py"
)

if not script_path.is_file():
    raise FileNotFoundError(
        f"Batch execution script not found: {script_path}"
    )

print("\nBatch execution script verified.")
print("Execution mode: READ-ONLY PREFLIGHT")
print("Scoring date: 2025-10-31")
print("Feature Delta version: 31")

# Preserve notebook arguments
original_argv = sys.argv.copy()

try:
    # Supply the existing batch script parameters
    sys.argv = [
        str(script_path),
        "--preflight",
        "--scoring-date",
        "2025-10-31",
        "--feature-delta-version",
        "31"
    ]

    print("\n=== STARTING BATCH PREFLIGHT ===")

    runpy.run_path(
        str(script_path),
        run_name="__main__"
    )

    print("\n=== PREFLIGHT EXECUTION COMPLETED ===")

finally:
    sys.argv = original_argv
