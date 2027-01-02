%sql
SELECT
    `ML Scoring Date` AS scoring_date,
    monthkey,
    model_version,
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    COUNT(DISTINCT audit_run_id) AS distinct_runs,

    COUNT_IF(accountID IS NULL) AS null_account_ids,
    COUNT_IF(churn_probability IS NULL) AS null_scores,
    COUNT_IF(primary_churn_driver IS NULL)
        AS null_primary_drivers,

    MIN(churn_probability) AS min_score,
    MAX(churn_probability) AS max_score,

    MIN(audit_load_timestamp) AS earliest_load,
    MAX(audit_load_timestamp) AS latest_load

FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

GROUP BY
    `ML Scoring Date`,
    monthkey,
    model_version

ORDER BY scoring_date;
