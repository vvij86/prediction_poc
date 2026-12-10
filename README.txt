from ml_mscs_mrt_random_forest_model import (
    RandomForestModelConfig,
    train_preliminary_random_forest
)

from ml_mscs_mrt_baseline_model import (
    get_experiment_summary_dataframe,
    build_model_comparison_dataframe
)

rf_config = RandomForestModelConfig()

print(rf_config)


=========

rf_result = train_preliminary_random_forest(
    spark=spark,
    config=rf_config
)

print(rf_result)


========

summary_df = get_experiment_summary_dataframe(
    spark=spark,
    run_id=rf_result["run_id"],
    results_table=rf_config.evaluation_results_table
)

display(summary_df)


=======
comparison_df = build_model_comparison_dataframe(
    spark=spark,
    results_table=rf_config.evaluation_results_table
)

display(comparison_df)


===========

