smoke_rf_3m_balanced = train_multi_horizon_tree_model(
    spark,
    MultiHorizonTreeConfig(
        algorithm="random_forest",
        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="balanced",
            smoke_test=True,
            smoke_rows_per_class=1000,
        ),
    ),
)

print(smoke_rf_3m_balanced)
