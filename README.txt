full_1m_balanced = baseline.train_multi_horizon_baseline_logistic_regression(
    spark,
    baseline.MultiHorizonBaselineConfig(
        horizon_months=1,
        class_weighting="balanced",
        smoke_test=False,
    ),
)

print(full_1m_balanced)
