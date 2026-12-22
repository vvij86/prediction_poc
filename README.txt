import mlflow
import catboost
import pyspark
import sys

print("MLflow:", mlflow.__version__)
print("CatBoost:", catboost.__version__)
print("PySpark:", pyspark.__version__)
print("Python:", sys.version)

print("MLflow location:", mlflow.__file__)
