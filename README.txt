SELECT
    as_of_date,
    target_churn_1m,
    target_churn_2m,
    target_churn_3m,
    COUNT(*) AS account_count
FROM mer_wealth_dev.mer_wealth_mra_mlops
    .member_retention_qa_ground_truth_1m_2m_3m
GROUP BY
    as_of_date,
    target_churn_1m,
    target_churn_2m,
    target_churn_3m
ORDER BY
    as_of_date,
    target_churn_1m,
    target_churn_2m,
    target_churn_3m;
