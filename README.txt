gbt_smoke_unweighted = train_multi_horizon_tree_model(
    spark,
    MultiHorizonTreeConfig(
        algorithm="gbt",
        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="unweighted",
            smoke_test=True,
            smoke_rows_per_class=1000,
        ),
    ),
)

pprint(gbt_smoke_unweighted)





gbt_smoke_balanced = train_multi_horizon_tree_model(
    spark,
    MultiHorizonTreeConfig(
        algorithm="gbt",
        baseline=MultiHorizonBaselineConfig(
            horizon_months=3,
            class_weighting="balanced",
            smoke_test=True,
            smoke_rows_per_class=1000,
        ),
    ),
)

pprint(gbt_smoke_balanced)


