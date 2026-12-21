full_1m = baseline.train_multi_horizon_baseline_logistic_regression(
    spark,
    baseline.MultiHorizonBaselineConfig(
        horizon_months=1,
        class_weighting="unweighted",
        smoke_test=False,
    ),
)

print(full_1m)
