from ml_mscs_mrt_target_labels import (
    assess_multi_horizon_outcome_coverage,
    run_multi_horizon_ground_truth_pipeline
)

coverage_diagnostics = assess_multi_horizon_outcome_coverage(
    spark,
    coverage_end_date="2026-04-30"
)

print(coverage_diagnostics)
