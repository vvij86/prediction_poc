experiment_id = "1074067138973232"

experiment = mlflow.set_experiment(
    experiment_id=experiment_id
)

print("Experiment ID:", experiment.experiment_id)
print("Experiment name:", experiment.name)









catboost_3m_unweighted_smoke = train_multi_horizon_catboost(
    spark,
    MultiHorizonBaselineConfig(
        horizon_months=3,
        class_weighting="unweighted",
        smoke_test=True,
        smoke_rows_per_class=1000,
    ),
    execution_mode="smoke",
    execution_config=CatBoostExecutionConfig(
        max_train_rows=10_000,
        max_validation_rows=5_000,
        absolute_max_train_rows=100_000,
        absolute_max_validation_rows=50_000,
        max_estimated_local_memory_mb=512,
        sampling_seed=42,
    ),
)

pprint(catboost_3m_unweighted_smoke)
