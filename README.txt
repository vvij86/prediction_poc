SELECT
    monthkey,
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS unique_accounts,
    COUNT(*) - COUNT(DISTINCT accountID) AS duplicate_records,
    MAX(audit_load_timestamp) AS last_updated
FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
GROUP BY monthkey
ORDER BY monthkey DESC;




DESCRIBE HISTORY
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
LIMIT 10;
