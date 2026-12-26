
Add the following mandatory business requirement to the
existing .github/copilot-instructions.md and the current
batch processing implementation requirements.

BEHAVIOURAL CHURN DRIVERS ONLY

- Primary and additional churn drivers displayed in Power BI
  must come only from approved behavioural features.

- Reuse the existing approved behavioural feature registry
  and business-friendly driver descriptions.

- Exclude demographic, product, tenure, database_code,
  member_source and technical features from displayed drivers.

- Retain all 82 approved model input features for prediction.

- Calculate SHAP contributions using the complete trained
  model and its actual fitted feature-vector mapping.

- Map transformed feature contributions back to the
  corresponding original behavioural features.

- Filter behavioural features after calculating the
  model contributions.

- Rank meaningful positive contributions towards churn.

- Do not fabricate churn drivers when no meaningful
  positive behavioural contribution exists.

- Do not retrain the model or change its feature contract.

Update the existing batch output mapping requirements and
MRT_BATCH_SCORING_DEV.md accordingly.

Do not implement full SHAP calculations at this stage.

Do not change the existing read-only preflight execution.

Do not create additional files or subfolders.

Keep this change minimal because we are about to begin
Databricks runtime validation.
