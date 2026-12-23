import catboost

print("CatBoost version:", catboost.__version__)



%pip install catboost==1.2.10




dbutils.library.restartPython()


from importlib import reload
from pprint import pprint

import ml_mscs_mrt_catboost
import ml_mscs_mrt_multi_horizon_tree_models

reload(ml_mscs_mrt_catboost)
reload(ml_mscs_mrt_multi_horizon_tree_models)

from ml_mscs_mrt_multi_horizon_tree_models import (
    collect_tree_runtime_precheck
)

catboost_runtime = collect_tree_runtime_precheck(
    spark,
    algorithm="catboost"
)

pprint(catboost_runtime)






pprint(catboost_runtime.get("memory"))

print("Warnings:", catboost_runtime.get("warnings"))





