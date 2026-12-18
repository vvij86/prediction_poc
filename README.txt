WITH deceased_accounts AS (
    SELECT DISTINCT
        q.account_id,
        q.as_of_date,
        q.target_churn_1m,
        q.target_churn_2m,
        q.target_churn_3m
    FROM mer_wealth_dev.mer_wealth_mra_mlops
        .member_retention_qa_ground_truth_1m_2m_3m q
    INNER JOIN mer_wealth_dev.mer_wealth_landing_edge
        .mscs_mrt_account_summary s
        ON q.account_id = s.accountID
    WHERE (
        s.dateOfDeath IS NOT NULL
        AND CAST(s.dateOfDeath AS DATE) <= q.as_of_date
    )
    OR COALESCE(
        CAST(s.deathIndicatorFlag AS BOOLEAN), FALSE
    ) = TRUE
)
SELECT
    as_of_date,
    COUNT(*) AS total_deceased_accounts,
    SUM(target_churn_1m) AS deceased_churned_1m,
    SUM(target_churn_2m) AS deceased_churned_2m,
    SUM(target_churn_3m) AS deceased_churned_3m
FROM deceased_accounts
GROUP BY as_of_date
ORDER BY as_of_date;
