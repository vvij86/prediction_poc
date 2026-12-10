
from ml_mscs_mrt_baseline_model import (
    get_experiment_summary_dataframe,
    build_model_comparison_dataframe
)

summary_df = get_experiment_summary_dataframe(
    spark=spark,
    run_id=xgb_result["run_id"],
    results_table=xgb_config.evaluation_results_table
)

display(summary_df)

=============

comparison_df = build_model_comparison_dataframe(
    spark=spark,
    results_table=xgb_config.evaluation_results_table
)

display(comparison_df)
