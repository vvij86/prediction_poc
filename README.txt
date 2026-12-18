%sql
SELECT
    as_of_date,
    COUNT(*) AS total_records,
    COUNT(DISTINCT account_id) AS distinct_accounts,
    COUNT(*) - COUNT(DISTINCT account_id)
        AS duplicate_or_null_keys,

    SUM(target_churn_1m) AS churn_1m,
    SUM(target_churn_2m) AS churn_2m,
    SUM(target_churn_3m) AS churn_3m,

    ROUND(AVG(target_churn_1m) * 100, 4) AS churn_rate_1m,
    ROUND(AVG(target_churn_2m) * 100, 4) AS churn_rate_2m,
    ROUND(AVG(target_churn_3m) * 100, 4) AS churn_rate_3m

FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_qa_ground_truth_1m_2m_3m

GROUP BY as_of_date
ORDER BY as_of_date;
