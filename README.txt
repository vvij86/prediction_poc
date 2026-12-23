gbt_balanced_full = globals().get("gbt_balanced_full", {})

for horizon in [1, 2, 3]:

    if horizon in gbt_balanced_full:
        print(f"Skipping completed GBT {horizon}M balanced")
        continue

    print(f"\nStarting GBT {horizon}M balanced")

    result = train_multi_horizon_tree_model(
        spark,
        MultiHorizonTreeConfig(
            algorithm="gbt",
            baseline=MultiHorizonBaselineConfig(
                horizon_months=horizon,
                class_weighting="balanced",
                smoke_test=False,
            ),
        ),
    )

    gbt_balanced_full[horizon] = result

    print(f"\nCompleted GBT {horizon}M balanced")
    pprint(result)

print("\nAll GBT balanced training runs completed")





















gbt_unweighted_full = globals().get("gbt_unweighted_full", {})

for horizon in [1, 2, 3]:

    if horizon in gbt_unweighted_full:
        print(f"Skipping completed GBT {horizon}M unweighted")
        continue

    print(f"\nStarting GBT {horizon}M unweighted")

    result = train_multi_horizon_tree_model(
        spark,
        MultiHorizonTreeConfig(
            algorithm="gbt",
            baseline=MultiHorizonBaselineConfig(
                horizon_months=horizon,
                class_weighting="unweighted",
                smoke_test=False,
            ),
        ),
    )

    gbt_unweighted_full[horizon] = result

    print(f"\nCompleted GBT {horizon}M unweighted")
    pprint(result)

print("\nAll GBT unweighted training runs completed")
