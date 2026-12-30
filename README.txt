import sys
import subprocess
import tempfile
from pathlib import Path

# Validate downloaded dependency inventory
assert len(packages) == 90, "Unexpected package count"
assert not duplicates, "Duplicate package versions found"

# Create an isolated temporary directory
test_dir = Path(tempfile.mkdtemp(prefix="mrt_serving_319_"))

# Save exact dependency versions
requirements_file = test_dir / "requirements_locked.txt"

requirements_file.write_text(
    "\n".join(
        f"{name}=={next(iter(versions))}"
        for name, versions in sorted(packages.items())
    ) + "\n"
)

print("Dependency lock file created:", requirements_file)

# Create an independent virtual environment
venv_dir = test_dir / "venv"

subprocess.run(
    [sys.executable, "-m", "venv", str(venv_dir)],
    check=True
)

venv_python = str(venv_dir / "bin" / "python")

print("Isolated environment created")

# Install the already downloaded company repository wheels
subprocess.run(
    [
        venv_python, "-I", "-m", "pip",
        "--disable-pip-version-check",
        "install",
        "--no-index",
        "--find-links", str(dependency_dir),
        "-r", str(requirements_file)
    ],
    check=True
)

# Validate dependency compatibility
subprocess.run(
    [venv_python, "-I", "-m", "pip", "check"],
    check=True
)

# Validate core imports
subprocess.run(
    [
        venv_python, "-I", "-c",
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
print("Core library imports: PASSED")
"""
    ],
    check=True
)

print("\nISOLATED ENVIRONMENT VALIDATION: PASSED")
