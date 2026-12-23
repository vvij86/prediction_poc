result = train_multi_horizon_tree_model(
    spark,
    MultiHorizonTreeConfig(
        algorithm="xgboost",
        baseline=MultiHorizonBaselineConfig(
            horizon_months=1,
            class_weighting="balanced",
            smoke_test=False,
        ),
    ),
)

full_xgb_balanced_results[1] = result

pprint(result)
