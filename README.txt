%sql
SELECT *
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024
LIMIT 20;

=======

%sql
SELECT
    as_of_date,
    COUNT(*) AS total_records
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024
GROUP BY as_of_date
ORDER BY as_of_date;
