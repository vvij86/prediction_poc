%sql
WITH old_gt AS (
    SELECT account_id, as_of_date, target_churn
    FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_prediction
    WHERE as_of_date BETWEEN '2024-04-30' AND '2025-10-31'
),
new_gt AS (
    SELECT account_id, as_of_date, target_churn
    FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024
)
SELECT
    COUNT_IF(o.account_id IS NULL) AS added_records,
    COUNT_IF(n.account_id IS NULL) AS missing_records,
    COUNT_IF(
        o.account_id IS NOT NULL
        AND n.account_id IS NOT NULL
        AND NOT (o.target_churn <=> n.target_churn)
    ) AS changed_churn_labels
FROM old_gt o
FULL OUTER JOIN new_gt n
    ON o.account_id = n.account_id
    AND o.as_of_date = n.as_of_date;
