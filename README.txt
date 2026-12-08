%sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT as_of_date) AS total_snapshots,
    MIN(as_of_date) AS first_snapshot,
    MAX(as_of_date) AS last_snapshot,
    COUNT(*) - COUNT(DISTINCT account_id, as_of_date)
        AS duplicate_keys,
    COUNT_IF(
        NOT (
            current_account_fum_amount
            <=> total_investment_value_asof
        )
    ) AS fum_mismatches
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_snapshot_start_apr2024;
