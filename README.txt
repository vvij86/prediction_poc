from importlib import reload
from pprint import pprint

import mlflow
import pyspark
import psutil

import ml_mscs_mrt_multi_horizon_tree_models as tree_models

reload(tree_models)

from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

from ml_mscs_mrt_multi_horizon_tree_models import (
    GBTHyperparameters,
    MultiHorizonTreeConfig,
    collect_tree_runtime_precheck,
    train_multi_horizon_tree_model,
)

gbt_runtime = collect_tree_runtime_precheck(
    spark,
    algorithm="gbt"
)

pprint(gbt_runtime)

print("Available RAM (MB):",
      psutil.virtual_memory().available // 1024**2)
