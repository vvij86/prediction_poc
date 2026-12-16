%sql
SELECT
    algorithm,
    experiment_type,
    classification_threshold,
    ROUND(roc_auc, 4) AS roc_auc,
    ROUND(pr_auc, 4) AS pr_auc,
    ROUND(precision, 4) AS precision,
    ROUND(recall, 4) AS recall,
    ROUND(f1, 4) AS f1,
    ROUND(lift_at_top_10pct, 4) AS lift_at_top_10pct
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results
WHERE run_status = 'SUCCESS'
  AND ground_truth_table_version = 20
  AND temporal_split_table_version = 0
ORDER BY roc_auc DESC
LIMIT 20;
