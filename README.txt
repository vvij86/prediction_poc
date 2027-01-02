%sql
SELECT
    `ML Scoring Date` AS scoring_date,
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    COUNT(DISTINCT audit_run_id) AS distinct_runs,
    MAX(audit_load_timestamp) AS latest_load
FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
GROUP BY `ML Scoring Date`;
