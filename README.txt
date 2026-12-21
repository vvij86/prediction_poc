from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig,
    train_multi_horizon_baseline_logistic_regression,
)

smoke_results = {}

for horizon in (1, 2, 3):
    smoke_results[horizon] = (
        train_multi_horizon_baseline_logistic_regression(
            spark,
            MultiHorizonBaselineConfig(
                horizon_months=horizon,
                class_weighting="unweighted",
                smoke_test=True,
                smoke_rows_per_class=1000,
            ),
        )
    )

    print(
        horizon,
        smoke_results[horizon]["run_id"],
        smoke_results[horizon]["metrics"],
    )
