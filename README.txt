%sql
SELECT risk_band, COUNT(*) AS account_count
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output
GROUP BY risk_band
ORDER BY account_count DESC;


=========

%sql
SELECT primary_churn_driver, COUNT(*) AS account_count
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output
GROUP BY primary_churn_driver
ORDER BY account_count DESC;



=======

%sql
SELECT churn_probability,
       risk_band,
       primary_churn_driver,
       additional_churn_drivers
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output
ORDER BY churn_probability DESC
LIMIT 100;
