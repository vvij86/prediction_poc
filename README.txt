import sys
import subprocess
import tempfile
from pathlib import Path
from importlib.metadata import version
from packaging.version import Version

# Confirm existing pip supports --python
assert Version(version("pip")) >= Version("22.3"), \
    "Existing pip version does not support --python"

# Validate previous download
assert len(packages) == 90
assert not duplicates

# Create fresh temporary directory
test_dir = Path(
    tempfile.mkdtemp(prefix="mrt_serving_319_")
)

# Save exact dependency versions
requirements_file = test_dir / "requirements_locked.txt"

requirements_file.write_text(
    "\n".join(
        f"{name}=={next(iter(versions))}"
        for name, versions in sorted(packages.items())
    ) + "\n"
)

# Create virtual environment WITHOUT ensurepip
venv_dir = test_dir / "venv"

subprocess.run(
    [
        sys.executable,
        "-m",
        "venv",
        "--without-pip",
        str(venv_dir)
    ],
    check=True
)

venv_python = str(venv_dir / "bin" / "python")

print("Isolated environment creation: PASSED")

# Use existing pip to manage only the new environment
pip_command = [
    sys.executable,
    "-m",
    "pip",
    "--python",
    venv_python
]

# Install previously downloaded dependencies
subprocess.run(
    pip_command + [
        "install",
        "--no-index",
        "--find-links", str(dependency_dir),
        "-r", str(requirements_file)
    ],
    check=True
)

print("Dependency installation: PASSED")

# Check for dependency conflicts
subprocess.run(
    pip_command + ["check"],
    check=True
)

print("Dependency compatibility: PASSED")

# Verify imports in the isolated Python environment
subprocess.run(
    [
        venv_python,
        "-I",
        "-c",
        """
import mlflow
import xgboost
import pandas
import numpy
import cloudpickle

print("MLflow:", mlflow.__version__)
print("XGBoost:", xgboost.__version__)
print("Pandas:", pandas.__version__)
print("NumPy:", numpy.__version__)
print("Cloudpickle:", cloudpickle.__version__)
print("Core imports: PASSED")
"""
    ],
    check=True
)

print("\nISOLATED ENVIRONMENT VALIDATION: PASSED")
