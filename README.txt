import mlflow
import shutil
import tempfile
from pathlib import Path
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

# Create a separate copy of the existing validated model
candidate_dir = Path(
    tempfile.mkdtemp(prefix="mrt_serving_v2_")
) / "model"

shutil.copytree(local_model_path, candidate_dir)

# Use the exact 90 successfully validated dependencies
locked_requirements = [
    line.strip()
    for line in requirements_file.read_text().splitlines()
    if line.strip()
]

assert len(locked_requirements) == 90

# Update requirements.txt and conda.yaml
mlflow.models.update_model_requirements(
    model_uri=str(candidate_dir),
    operation="add",
    requirement_list=locked_requirements
)

# Verify the saved dependency configuration
saved_requirements = (
    candidate_dir / "requirements.txt"
).read_text().splitlines()

def requirement_map(lines):
    result = {}
    for line in lines:
        line = line.strip()
        if line and not line.startswith("#"):
            req = Requirement(line)
            result[canonicalize_name(req.name)] = str(req.specifier)
    return result

assert (
    requirement_map(saved_requirements)
    == requirement_map(locked_requirements)
), "Dependency configuration mismatch"

assert (candidate_dir / "MLmodel").read_bytes() == (
    Path(local_model_path) / "MLmodel"
).read_bytes(), "Model metadata unexpectedly changed"

print("Model artifact copy: PASSED")
print("Dependency configuration: PASSED")
print("Total pinned dependencies:", len(locked_requirements))

# Register a new version under the existing model name
mlflow.set_registry_uri("databricks-uc")

registered_v2 = mlflow.register_model(
    model_uri=str(candidate_dir),
    name=REGISTERED_MODEL_NAME,
    await_registration_for=300,
    tags={
        "source_model_version": "1",
        "source_serving_run_id": str(SERVING_RUN_ID),
        "serving_mlflow_version": "3.19.0",
        "prediction_parity": "passed_8_synthetic_cases",
        "classification_threshold": "0.64",
        "retrained": "false"
    }
)

NEW_MODEL_VERSION = registered_v2.version

print("\nMODEL REGISTRATION COMPLETED")
print("Model name:", registered_v2.name)
print("New version:", NEW_MODEL_VERSION)
print("Status:", registered_v2.status)

print(
    "Registered URI:",
    f"models:/{REGISTERED_MODEL_NAME}/{NEW_MODEL_VERSION}"
)
