full_3m_balanced = baseline.train_multi_horizon_baseline_logistic_regression(
    spark,
    baseline.MultiHorizonBaselineConfig(
        horizon_months=3,
        class_weighting="balanced",
        smoke_test=False,
    ),
)

print(full_3m_balanced)
