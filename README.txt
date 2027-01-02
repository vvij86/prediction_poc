%sql
SELECT
    monthkey,
    `ML Scoring Date`,
    audit_run_id,
    MIN(audit_load_timestamp) AS first_loaded,
    MAX(audit_load_timestamp) AS last_loaded,
    COUNT(*) AS total_records
FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
GROUP BY
    monthkey,
    `ML Scoring Date`,
    audit_run_id;



    %sql
DESCRIBE HISTORY
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
LIMIT 2;
