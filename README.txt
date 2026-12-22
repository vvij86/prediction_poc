full_rf_balanced_results = {}

for horizon in (3, 2, 1):

    print(f"\nStarting Random Forest {horizon}M balanced")

    result = train_multi_horizon_tree_model(
        spark,
        MultiHorizonTreeConfig(
            algorithm="random_forest",
            baseline=MultiHorizonBaselineConfig(
                horizon_months=horizon,
                class_weighting="balanced",
                smoke_test=False,
            ),
        ),
    )

    full_rf_balanced_results[horizon] = result

    print(f"Completed Random Forest {horizon}M balanced")
    print(result)
