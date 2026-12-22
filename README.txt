full_xgb_3m_results = {}

for weighting in ("unweighted", "balanced"):

    print(f"XGBoost 3M full training: {weighting}")

    result = train_multi_horizon_tree_model(
        spark,
        MultiHorizonTreeConfig(
            algorithm="xgboost",
            baseline=MultiHorizonBaselineConfig(
                horizon_months=3,
                class_weighting=weighting,
                smoke_test=False,
            ),
        ),
    )

    full_xgb_3m_results[weighting] = result

    print(result)
