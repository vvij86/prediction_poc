%sql
SELECT
    algorithm,
    prediction_horizon,
    train_start_date,
    train_end_date,
    validation_start_date,
    validation_end_date,
    test_start_date,
    test_end_date,
    COUNT(*) AS evaluation_records
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results
GROUP BY 1,2,3,4,5,6,7,8
ORDER BY algorithm;
