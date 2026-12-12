%sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID, monthkey)
        AS unique_account_snapshots,
    COUNT(DISTINCT monthkey) AS snapshot_count,
    COUNT(CASE WHEN primary_churn_driver IS NULL
        THEN 1 END) AS no_behavioural_driver,
    COUNT(CASE WHEN current_account_fum_amount IS NULL
        THEN 1 END) AS missing_fum,
    MIN(churn_probability) AS min_probability,
    MAX(churn_probability) AS max_probability
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output;
