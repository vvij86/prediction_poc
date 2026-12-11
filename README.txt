Cell 3 of ML_Model_Scoring is repeatedly failing with different runtime errors. The current error is FIELD_NOT_FOUND: No such struct field 'label'.

Instead of fixing only the current error, perform a focused end-to-end review of ml_mscs_mrt_model_scoring.py.

- Trace the exact root cause of the missing label field.
- Compare scoring data preparation with the existing successfully executed baseline and XGBoost tuning modules.
- Verify the mapping between target_churn and label.
- Check all DataFrame column references against actual source schemas and intermediate DataFrame schemas.
- Check duplicate columns, missing columns, aliases and column references after joins and transformations.
- Verify the saved pipeline's expected input columns and output schema.
- Check probability extraction, SHAP feature mapping, evaluation metrics, STM mappings and persistence logic for similar runtime issues.
- Strictly verify API compatibility with Spark 4.1.0, XGBoost 3.1.1 and Databricks ML Runtime 18 LTS.
- Perform lightweight checks using a small VALIDATION sample before repeating the entire 1,000-record smoke test.

Apply all necessary scoring-related fixes directly to ml_mscs_mrt_model_scoring.py.

Preserve all existing business rules, FRS risk bands, STM columns, selected model, primary churn driver and up to five additional churn drivers.

Ensure target_churn and label are used only for evaluation, never as model input features.

Do not retrain the model, modify existing source tables, change historical features, access TEST data or execute full-volume scoring.

Provide a concise summary of the fixes applied and confirm which notebook cells I need to rerun.
