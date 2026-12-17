%sql
SELECT
    as_of_date,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT account_id) AS distinct_accounts
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
GROUP BY as_of_date;
