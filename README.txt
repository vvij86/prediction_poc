import sys
import runpy
import importlib
from pathlib import Path
from importlib.metadata import version

import mlflow
import xgboost

# -------------------------------------------------
# 1. Verify runtime dependencies
# -------------------------------------------------

print("=== BATCH JOB RUNTIME VERIFICATION ===")

required_modules = [
    "databricks.sdk.config",
    "pydantic",
    "google.protobuf",
    "mlflow",
    "xgboost"
]

for module_name in required_modules:
    importlib.import_module(module_name)
    print(f"{module_name}: AVAILABLE")

print("Databricks SDK:", version("databricks-sdk"))
print("Pydantic:", version("pydantic"))
print("Protobuf:", version("protobuf"))
print("MLflow:", getattr(mlflow, "__version__", "Unknown"))
print("XGBoost:", getattr(xgboost, "__version__", "Unknown"))

# -------------------------------------------------
# 2. Verify batch execution script
# -------------------------------------------------

script_path = Path(
    "/Workspace/Shared/vijay.vignesh@marsh.com/"
    ".bundle/member_retention/dev/files/notebook/"
    "05_ml_mscs_mrt_batch_execution.py"
)

if not script_path.is_file():
    raise FileNotFoundError(
        f"Batch execution script not found: {script_path}"
    )

print("\nBatch execution script verified.")

# -------------------------------------------------
# 3. Batch execution configuration
# -------------------------------------------------

execution_mode = "SMOKE_TEST"
input_mode = "FEATURE_TABLE"
scoring_date = "2025-10-31"
feature_delta_version = 31
smoke_limit = 1000

print("\n=== BATCH EXECUTION CONFIGURATION ===")
print("Execution mode:", execution_mode)
print("Input mode:", input_mode)
print("Scoring date:", scoring_date)
print("Feature Delta version:", feature_delta_version)
print("Smoke limit:", smoke_limit)
print("Database writes: DISABLED")

# -------------------------------------------------
# 4. Execute batch scoring
# -------------------------------------------------

original_argv = sys.argv.copy()

try:
    sys.argv = [
        str(script_path),
        "--execution-mode", execution_mode,
        "--input-mode", input_mode,
        "--scoring-date", scoring_date,
        "--feature-delta-version", str(feature_delta_version),
        "--smoke-limit", str(smoke_limit)
    ]

    print("\n=== STARTING BATCH SMOKE TEST ===")

    runpy.run_path(
        str(script_path),
        run_name="__main__"
    )

    print("\n=== BATCH SMOKE TEST COMPLETED ===")

finally:
    sys.argv = original_argv
