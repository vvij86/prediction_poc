Make a minimal fix in 04_ml_mscs_mrt_batch_validation.py,
inside validate_contracts().

Databricks preflight now passes all mandatory dependency
checks and successfully retrieves the MLflow artifacts,
but reports blocked_contract_mismatch.

Our actual saved model metadata uses:

- raw_features
- feature_schema (list of dictionaries containing
  name, data_type and nullable)
- numeric_features
- categorical_features
- horizon_months
- selected_threshold

Update the existing contract parser to:

1. Support feature_schema as an additional fallback
   when features and final_model_features are absent.

2. Where raw_features is provided, validate its
   consistency with the parsed feature schema.

3. Support classification_threshold, selected_threshold
   and threshold as scoring contract field names.

4. Validate that all available threshold evidence
   consistently matches the configured threshold 0.64.

Preserve all existing validation safeguards, including
82 raw features, 78 numeric features, 4 categorical
features, datatypes, forbidden features, model URI,
run ID and 3-month horizon.

Do not bypass validation, hardcode missing evidence
or modify the saved MLflow artifacts.

Modify only the necessary validation code.

Do not inspect or rewrite unrelated files.
Do not create files or subfolders.
Do not change dependencies, job parameters or model.
Do not retrain anything.

Perform syntax validation and provide a brief summary.
Keep the implementation minimal to conserve credits.
