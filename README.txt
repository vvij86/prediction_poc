from ml_mscs_mrt_target_labels import run_target_label_pipeline

SCHEMA = "mer_wealth_dev.mer_wealth_mra_mlops"

FEATURE_TABLE = (
    f"{SCHEMA}.member_retention_features_snapshot_start_apr2024"
)

TARGET_TABLE = (
    f"{SCHEMA}.member_retention_ground_truth_6month_apr2024"
)

snapshot_dates = [
    str(row.as_of_date)
    for row in spark.sql(f"""
        SELECT DISTINCT as_of_date
        FROM {FEATURE_TABLE}
        WHERE as_of_date BETWEEN '2024-04-30'
                             AND '2025-10-31'
        ORDER BY as_of_date
    """).collect()
]

assert len(snapshot_dates) == 19
assert not spark.catalog.tableExists(TARGET_TABLE)

for i, as_of_date in enumerate(snapshot_dates, start=1):

    print(f"Processing {i}/19: {as_of_date}")

    run_target_label_pipeline(
        spark=spark,
        as_of_date=as_of_date,
        outcome_horizon_mode="calendar_months",
        outcome_horizon_value=6,
        persist_output=True,
        target_table_name=TARGET_TABLE,
        feature_table_name=FEATURE_TABLE
    )

    print(f"Completed: {as_of_date}")

print("All 19 ground truth snapshots completed.")
