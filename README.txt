assert smoke_result["smoke_test_passed"] is True

tuning_result = run_focused_xgboost_tuning(
    spark,
    tuning_config
)

print(tuning_result["parent_run_id"])
