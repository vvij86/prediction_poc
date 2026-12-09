import xgboost
import pyspark

print("XGBoost version:", xgboost.__version__)
print("PySpark version:", pyspark.__version__)
print("Spark version:", spark.version)

from xgboost.spark import SparkXGBClassifier

print("SparkXGBClassifier imported successfully")
