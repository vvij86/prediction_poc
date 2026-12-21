import pyspark
import mlflow
import importlib
import ml_mscs_mrt_baseline_model as baseline

print("PySpark:", pyspark.__version__)
print("Spark:", spark.version)
print("MLflow:", mlflow.__version__)

importlib.reload(baseline)

print(baseline.__file__)
