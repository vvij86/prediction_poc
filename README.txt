from ml_mscs_mrt_temporal_split import (
    run_temporal_split_pipeline
)

from ml_mscs_mrt_config import (
    TARGET_OUTCOME_HORIZON_DAYS,
    GROUND_TRUTH_SOURCE_COVERAGE_END_DATE
)

SCHEMA = "mer_wealth_dev.mer_wealth_mra_mlops"

GROUND_TRUTH_TABLE = (
    f"{SCHEMA}."
    "member_retention_ground_truth_6month_snapshot_start_apr2024"
)

TARGET_TABLE = (
    f"{SCHEMA}."
    "member_retention_temporal_split_assignment_6month_snapshot_start_apr2024"
)

result = run_temporal_split_pipeline(
    spark=spark,
    ground_truth_table_name=GROUND_TRUTH_TABLE,
    target_table_name=TARGET_TABLE,
    outcome_horizon_days=TARGET_OUTCOME_HORIZON_DAYS,
    outcome_horizon_mode="calendar_months",
    outcome_horizon_value=6,
    source_coverage_end_date=GROUND_TRUTH_SOURCE_COVERAGE_END_DATE,
    train_ratio=0.70,
    validation_ratio=0.15,
    test_ratio=0.15,
    purge_days=0,
    dry_run=True,
    persist_output=False
)

result
