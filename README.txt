%sql
DESCRIBE HISTORY
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
LIMIT 1;



%sql
SELECT
    monthkey,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    COUNT_IF(accountID IS NULL) AS null_accounts,
    COUNT_IF(churn_probability IS NULL) AS null_scores,
    COUNT(DISTINCT audit_run_id) AS audit_runs
FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
GROUP BY monthkey
ORDER BY monthkey;




%sql
SELECT COUNT(*) AS duplicate_key_groups
FROM (
    SELECT accountID, monthkey
    FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
    GROUP BY accountID, monthkey
    HAVING COUNT(*) > 1
);







