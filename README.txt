summary_df = get_experiment_summary_dataframe(
    spark=spark,
    run_id=rf_result["run_id"],
    results_table=rf_config.evaluation_results_table
)

display(summary_df)



======

comparison_df = build_model_comparison_dataframe(
    spark=spark,
    results_table=rf_config.evaluation_results_table
)

display(comparison_df)
