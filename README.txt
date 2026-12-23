full_xgb_balanced_results = {}

for horizon in [3, 2, 1]:

    print(f"\nStarting XGBoost {horizon}M balanced")

    result = train_multi_horizon_tree_model(
        spark,
        MultiHorizonTreeConfig(
            algorithm="xgboost",
            baseline=MultiHorizonBaselineConfig(
                horizon_months=horizon,
                class_weighting="balanced",
                smoke_test=False,
            ),
        ),
    )

    full_xgb_balanced_results[horizon] = result

    print(f"\nCompleted XGBoost {horizon}M balanced")

    pprint(result)
