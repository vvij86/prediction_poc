ml_mscs_mrt_catboost_execution


import sys
import mlflow
import pyspark
import catboost
import psutil

print("Python:", sys.version)
print("Spark:", spark.version)
print("PySpark:", pyspark.__version__)
print("MLflow:", mlflow.__version__)
print("CatBoost:", catboost.__version__)

memory = psutil.virtual_memory()

print("Total RAM (MB):", memory.total // 1024**2)
print("Available RAM (MB):", memory.available // 1024**2)





from pprint import pprint

from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

from ml_mscs_mrt_catboost import (
    CatBoostExecutionConfig,
    train_multi_horizon_catboost
)

from ml_mscs_mrt_multi_horizon_tree_models import (
    collect_tree_runtime_precheck
)

print("Project imports successful")





catboost_runtime = collect_tree_runtime_precheck(
    spark,
    algorithm="catboost"
)

pprint(catboost_runtime)

print("\nMemory details:")
pprint(catboost_runtime.get("memory"))

print("\nWarnings:")
pprint(catboost_runtime.get("warnings"))
