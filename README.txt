%pip install --no-deps databricks-sdk==0.67.0 pydantic==2.10.6 protobuf==5.29.4


dbutils.library.restartPython()


import mlflow
import pydantic
import google.protobuf
from databricks.sdk.config import Config
from importlib.metadata import version

print("MLflow:", mlflow.__version__)
print("Databricks SDK:", version("databricks-sdk"))
print("Pydantic:", pydantic.__version__)
print("Protobuf:", google.protobuf.__version__)

print("Import compatibility check passed")
