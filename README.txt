from ml_mscs_mrt_xgboost_tuning import (
    XGBoostTuningConfig,
    run_focused_xgboost_tuning
)

tuning_config = XGBoostTuningConfig(
    mlflow_experiment_name=None,
    run_name="mrt_xgboost_focused_tuning",
    threshold_start=0.30,
    threshold_end=0.60,
    threshold_step=0.05,
    num_workers=2
)

print(tuning_config)
