import platform
from importlib import metadata

print("Python:", platform.python_version())
print("Spark:", spark.version)

for package in (
    "pyspark",
    "mlflow",
    "xgboost",
    "catboost",
    "catboost-spark",
    "databricks-sdk",
    "pydantic",
    "protobuf",
    "dbt-databricks",
):
    try:
        version = metadata.version(package)
    except metadata.PackageNotFoundError:
        version = "Not installed as a Python distribution"

    print(f"{package}: {version}")
