dt_result = train_preliminary_decision_tree(
    spark,
    config=dt_config
)

print(dt_result)


========

results_table = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_model_evaluation_results"
)

summary_df = get_experiment_summary_dataframe(
    spark,
    run_id=dt_result["run_id"],
    results_table=results_table
)

display(summary_df)


============
comparison_df = build_model_comparison_dataframe(
    spark,
    results_table=results_table
)

display(comparison_df)
