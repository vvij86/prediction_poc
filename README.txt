from pprint import pprint

from ml_mscs_mrt_multi_horizon_tree_models import (
    collect_tree_runtime_precheck
)

pprint(
    collect_tree_runtime_precheck(
        spark,
        algorithm="catboost"
    )
)
