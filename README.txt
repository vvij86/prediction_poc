from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

from ml_mscs_mrt_multi_horizon_tree_models import (
    MultiHorizonTreeConfig,
    train_multi_horizon_tree_model
)

for weighting in ("unweighted", "balanced"):

    print(f"XGBoost 3M smoke: {weighting}")

    result = train_multi_horizon_tree_model(
        spark,
        MultiHorizonTreeConfig(
            algorithm="xgboost",
            baseline=MultiHorizonBaselineConfig(
                horizon_months=3,
                class_weighting=weighting,
                smoke_test=True,
                smoke_rows_per_class=1000,
            ),
        ),
    )

    print(result)
