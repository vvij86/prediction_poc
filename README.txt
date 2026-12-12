Retrieve the exact 72 original input features used by the selected XGBoost model.

Explicit MLflow run ID: c8ffff15b62a42f18136e20f402de2ff
Candidate: recall_focus_deeper_ensemble
Model URI: runs:/c8ffff15b62a42f18136e20f402de2ff/pipeline_model
Ground truth table version: 20
Temporal split table version: 0

Use the selected run's lineage metadata, included_features_json, evaluation table or fitted pipeline metadata. Review ml_mscs_mrt_model_scoring.py for the existing lineage resolution logic.

Do not select the latest run automatically or use classification_threshold=0.30 to identify the model. Use the explicit run ID above. Our selected scoring threshold remains 0.50.

Return the exact original feature names as a copyable JSON list and confirm the feature count is 72. Do not return the 521 transformed vector slots instead.

Read-only activity. Do not modify code, tables or models. Do not execute scoring or training.
