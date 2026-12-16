%sql
SELECT
    algorithm,
    experiment_type,
    classification_threshold,

    -- Model performance metrics
    ROUND(roc_auc, 4) AS roc_auc,
    ROUND(pr_auc, 4) AS pr_auc,
    ROUND(accuracy, 4) AS accuracy,
    ROUND(precision, 4) AS precision,
    ROUND(recall, 4) AS recall,
    ROUND(f1, 4) AS f1_score,

    -- Complete confusion matrix
    CAST(confusion_tp AS BIGINT) AS true_positive,
    CAST(confusion_tn AS BIGINT) AS true_negative,
    CAST(confusion_fp AS BIGINT) AS false_positive,
    CAST(confusion_fn AS BIGINT) AS false_negative,

    -- Error rates
    ROUND(false_positive_rate, 4) AS false_positive_rate,
    ROUND(false_negative_rate, 4) AS false_negative_rate,

    -- Business prioritisation metrics
    ROUND(lift_at_top_10pct, 4) AS lift_at_top_10pct,
    ROUND(churn_capture_rate_at_top_10pct, 4)
        AS churn_capture_rate_at_top_10pct,

    ROUND(predicted_churn_pct * 100, 2)
        AS predicted_churn_percentage

FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

WHERE run_status = 'SUCCESS'
  AND ground_truth_table_version = 20
  AND temporal_split_table_version = 0

  AND (
      (
          algorithm IN (
              'logistic_regression',
              'decision_tree',
              'random_forest'
          )
          AND experiment_type = 'baseline_preliminary'
      )
      OR
      (
          algorithm = 'xgboost'
          AND mlflow_run_id =
              'c8ffff15b62a42f18136e20f402de2ff'
      )
  )

ORDER BY roc_auc DESC;
