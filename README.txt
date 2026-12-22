import pyspark
import mlflow
import xgboost

print("PySpark:", pyspark.__version__)
print("MLflow:", mlflow.__version__)
print("XGBoost:", xgboost.__version__)

from pprint import pprint
from ml_mscs_mrt_multi_horizon_tree_models import (
    collect_tree_runtime_precheck
)

pprint(
    collect_tree_runtime_precheck(
        spark,
        algorithm="xgboost"
    )
)
