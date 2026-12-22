from pprint import pprint

from ml_mscs_mrt_multi_horizon_tree_models import (
    collect_tree_runtime_precheck
)

catboost_runtime = collect_tree_runtime_precheck(
    spark,
    algorithm="catboost"
)

pprint(catboost_runtime)
