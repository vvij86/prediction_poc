Provide the exact updated Databricks Python notebook execution cells for the existing ML_Model_Scoring notebook.

Provide individual Python code blocks with cell numbers, not notebook JSON.

Reuse the previously successful scoring configuration, including exact training table names, explicit MLflow lineage, classification threshold 0.50 and deferred normalized dimension FK checks.

Enable behavioural_drivers_only=True and full-population SHAP.

Include:
1. Module import and reload.
2. Updated scoring configuration.
3. Lightweight 1000-account VALIDATION smoke test.
4. Smoke test result display.
5. Full-population scoring and SHAP execution.
6. Full output summary.
7. Risk band and primary churn driver distribution.
8. Display 100 full output records.

Do not modify any files or execute jobs.
Do not retrain, tune or repeat separate TEST evaluation.
