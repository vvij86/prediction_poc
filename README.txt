Follow .github/copilot-instructions.md.

Make a minimal, backward-compatible enhancement to ml_mscs_mrt_baseline_model.py to support Logistic Regression hyperparameter tuning.

1. Extend MultiHorizonBaselineConfig by appending the following optional fields with defaults:
   reg_param: float = 0.0
   elastic_net_param: float = 0.0
   max_iter: int = 100
   mlflow_run_name: str | None = None

2. In train_multi_horizon_baseline_logistic_regression, pass the configured regParam, elasticNetParam and maxIter values to the Spark LogisticRegression estimator.

3. Support the optional mlflow_run_name override. If it is None, preserve the existing preliminary run naming convention. Preserve the existing smoke-test suffix behaviour.

4. Validate that reg_param is non-negative, elastic_net_param is between 0 and 1, and max_iter is positive.

5. Ensure MLflow logs the actual configured hyperparameters using the existing parameter names reg_param, elastic_net_param and max_iter.

6. Preserve all existing feature selection, preprocessing, class weighting, temporal split handling, dataset version logging, validation metrics, model artifact paths and inference verification.

7. Preserve existing default model behaviour and backward compatibility. Do not modify the separate 6-month preliminary baseline training implementation, other model algorithms, data engineering modules or model registration logic.

8. Do not register or promote any champion model.

9. Do not install local dependencies or execute full-volume training locally. Perform syntax/static validation only where available.

10. Show the exact code changes and confirm that the original default configuration remains unchanged.

The Databricks runtime uses PySpark 4.1.0 and MLflow 3.8.1.
