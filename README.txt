from datetime import date
import calendar

from ml_mscs_mrt_consolidated_features import (
    run_consolidated_feature_pipeline
)

TARGET_TABLE = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_features_apr2024"
)

snapshot_dates = []

for year in range(2024, 2027):
    for month in range(1, 13):

        last_day = calendar.monthrange(year, month)[1]
        snapshot_date = date(year, month, last_day)

        if date(2024, 4, 30) <= snapshot_date <= date(2026, 7, 31):
            snapshot_dates.append(snapshot_date.isoformat())

assert len(snapshot_dates) == 28
assert not spark.catalog.tableExists(TARGET_TABLE)

print(f"Total snapshots: {len(snapshot_dates)}")
print(f"Target table: {TARGET_TABLE}")

for i, as_of_date in enumerate(snapshot_dates, start=1):

    print(f"Processing {i}/28: {as_of_date}")

    run_consolidated_feature_pipeline(
        spark=spark,
        as_of_date=as_of_date,
        persist_output=True,
        target_table_name=TARGET_TABLE
    )

    print(f"Completed: {as_of_date}")

print("All 28 historical snapshots completed.")
