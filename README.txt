import mlflow
from importlib.metadata import version, requires

print("MLflow version:", mlflow.__version__)
print("SDK version:", version("databricks-sdk"))

print("MLflow SDK requirements:", [
    r for r in (requires("mlflow-skinny") or [])
    if "databricks-sdk" in r.lower()
])

from databricks.sdk.config import Config

print("SDK import successful")
