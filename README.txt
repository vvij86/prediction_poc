smoke_1m = baseline.train_multi_horizon_baseline_logistic_regression(
    spark,
    baseline.MultiHorizonBaselineConfig(
        horizon_months=1,
        class_weighting="unweighted",
        smoke_test=True,
        smoke_rows_per_class=1000,
    ),
)

print(smoke_1m)
