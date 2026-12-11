We have completed full-volume XGBoost hyperparameter tuning and selected recall_focus_deeper_ensemble as our preliminary model for ML scoring.

Use the successful full-volume tuning experiment, not the smoke test.

Please identify and confirm:

- Selected candidate's MLflow run ID.
- Saved model artifact URI.
- Availability of the complete fitted preprocessing and classification pipeline.
- Exact ground truth and temporal split table names used during training.
- Availability of the 842,259 reserved TEST records for independent evaluation and scoring.
- Availability of accountID, fundID, membernumber, fundjoindate, as_of_date and current_account_fum_amount for ML output mapping.
- Supported approach for account-level SHAP contributions to derive primary and additional churn drivers.

Do not retrain any model, execute scoring, modify code or create tables yet.

Provide findings and the recommended model-loading approach.
