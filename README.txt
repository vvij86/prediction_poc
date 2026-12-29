SELECT
    monthkey,
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS unique_accounts,
    COUNT(*) - COUNT(DISTINCT accountID) AS duplicate_records
FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput
GROUP BY monthkey
ORDER BY monthkey DESC;
