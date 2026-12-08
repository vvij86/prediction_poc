%sql
WITH split_summary AS (
    SELECT
        split_type,
        MIN(as_of_date) AS first_snapshot,
        MAX(as_of_date) AS last_snapshot,
        COUNT(DISTINCT as_of_date) AS snapshots,
        COUNT(*) AS total_records,
        COUNT_IF(target_churn = 1) AS churn_records,
        COUNT_IF(
            NOT (is_outcome_observable <=> TRUE)
            AND split_type IN ('TRAIN', 'VALIDATION', 'TEST')
        ) AS unobservable_outcomes
    FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024
    GROUP BY split_type
)
SELECT *
FROM split_summary
ORDER BY first_snapshot;
