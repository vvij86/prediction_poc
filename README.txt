%pip install catboost==1.2.10


dbutils.library.restartPython()



import catboost
import sys
from catboost import CatBoostClassifier

print("CatBoost version:", catboost.__version__)
print("Python version:", sys.version)
print("Spark version:", spark.version)

print("CatBoost import successful")
