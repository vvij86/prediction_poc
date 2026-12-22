from ml_mscs_mrt_multi_horizon_tree_models import (
    collect_tree_runtime_precheck
)

print(
    collect_tree_runtime_precheck(
        spark,
        algorithm="random_forest"
    )
)
