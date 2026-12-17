USE CATALOG mer_wealth_dev;
USE SCHEMA mer_wealth_mra_mlops;

DROP TABLE IF EXISTS member_retention_churn_model_output_sample;

DROP TABLE IF EXISTS member_retention_churn_model_output_smoke;

DROP TABLE IF EXISTS member_retention_features_bkp_20261204;

DROP TABLE IF EXISTS member_retention_ground_truth;

DROP TABLE IF EXISTS member_retention_ground_truth_3month_bkp_20261204;

DROP TABLE IF EXISTS member_retention_ground_truth_3month_prediction;

DROP TABLE IF EXISTS member_retention_ground_truth_6month_bkp_20261204;

DROP TABLE IF EXISTS member_retention_ground_truth_6month_prediction;

DROP TABLE IF EXISTS member_retention_model_evaluation_results_xgboost_tuning_smoke;

DROP TABLE IF EXISTS member_retention_temporal_split_assignment_6month_prediction;
