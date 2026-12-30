from importlib.metadata import version, PackageNotFoundError

packages = [
    "mlflow",
    "mlflow-skinny",
    "Flask",
    "Flask-CORS",
    "xgboost",
    "pandas",
    "numpy",
    "cloudpickle",
    "databricks-sdk",
    "pydantic",
    "protobuf"
]

for package in packages:
    try:
        print(f"{package:20} : {version(package)}")
    except PackageNotFoundError:
        print(f"{package:20} : Not installed")
