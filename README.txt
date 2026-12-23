xgb_3m_unweighted_smoke = train_multi_horizon_tree_model(
    spark,
    MultiHorizonTreeConfig(
        algorithm="xgboost",
        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="unweighted",
            smoke_test=True,
            smoke_rows_per_class=1000,
        ),
    ),
)

pprint(xgb_3m_unweighted_smoke)
