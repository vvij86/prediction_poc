from ml_mscs_mrt_xgboost_tuning import (
    XGBoostTuningSmokeTestConfig,
    run_xgboost_tuning_smoke_test
)

smoke_config = XGBoostTuningSmokeTestConfig(
    mlflow_experiment_name=None,
    run_name="mrt_xgboost_tuning_smoke_test",
    train_limit=5000,
    validation_limit=2000,
    threshold_start=0.30,
    threshold_end=0.60,
    threshold_step=0.05,
    num_workers=2
)

print(smoke_config)

=====

smoke_result = run_xgboost_tuning_smoke_test(
    spark,
    smoke_config
)

print(smoke_result["smoke_test_passed"])
print(smoke_result["run_id"])


=====
display(
    smoke_result["recommendation"]["recommended"]
)
