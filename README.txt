from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

from ml_mscs_mrt_multi_horizon_tree_models import (
    MultiHorizonTreeConfig,
    train_multi_horizon_tree_model
)

smoke_rf_3m_unweighted = train_multi_horizon_tree_model(
    spark,
    MultiHorizonTreeConfig(
        algorithm="random_forest",
        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="unweighted",
            smoke_test=True,
            smoke_rows_per_class=1000,
        ),
    ),
)

print(smoke_rf_3m_unweighted)
