SELECT
    monthkey,
    COUNT(*) AS row_count
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output
GROUP BY monthkey
ORDER BY monthkey DESC
LIMIT 12;





SELECT
    risk_band,
    retention_category,
    MIN(churn_probability) AS min_score,
    MAX(churn_probability) AS max_score,
    COUNT(*) AS row_count
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output
GROUP BY risk_band, retention_category
ORDER BY risk_band, retention_category;
