%sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT as_of_date) AS total_snapshots,
    MIN(as_of_date) AS first_snapshot,
    MAX(as_of_date) AS last_snapshot,
    COUNT_IF(target_churn = 1) AS churn_records,
    COUNT_IF(target_churn = 0) AS non_churn_records,
    ROUND(100.0 * COUNT_IF(target_churn = 1)
        / COUNT(*), 2) AS churn_pct,
    COUNT_IF(
        target_churn IS NULL
        OR target_churn NOT IN (0, 1)
    ) AS invalid_labels,
    COUNT(*) - COUNT(DISTINCT account_id, as_of_date)
        AS duplicate_keys
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024;
