%sql
DESCRIBE HISTORY
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2;




%sql
SELECT
    as_of_date,
    COUNT(*) AS total_records,
    COUNT(DISTINCT account_id) AS unique_accounts,
    COUNT(*) - COUNT(DISTINCT account_id)
        AS duplicate_records
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
VERSION AS OF 31
WHERE as_of_date = DATE '2025-10-31'
GROUP BY as_of_date;




