%sql
SELECT
    as_of_date,
    split_type,
    COUNT(*) AS total_records,
    MIN(outcome_start_date) AS outcome_start,
    MAX(outcome_end_date) AS outcome_end
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024
GROUP BY as_of_date, split_type
ORDER BY as_of_date, split_type;

≈=========
%sql
DESCRIBE TABLE mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results;
