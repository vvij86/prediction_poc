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





2934977

Implemented and validated batch generation of churn predictions, provisional risk bands, retention categories and model metadata using the 3-month XGBoost candidate model. Successfully scored 842,259 accounts with zero duplicate records, missing accounts or invalid scores. Full-volume prediction generation has been validated in DEV. Final business approval of risk and retention categorisation remains pending.

2934969

Implemented the end-to-end batch-scoring pipeline in Databricks with modular Python components, parameterised job execution, feature snapshot validation, SHAP integration and a standardised 15-column output schema. Successfully validated full-volume scoring and same-month Delta MERGE persistence for 842,259 accounts in the DEV provisional output table.

2934850

Implemented SHAP-based global and account-level model explainability, including feature importance analysis, primary churn drivers and additional behavioural churn drivers. Account-level explainability has been successfully validated across 842,259 accounts in DEV.








