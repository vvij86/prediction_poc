Our immediate objective is to generate a preliminary ML output sample table for Power BI integration, not to populate the actual normalized target tables.

Please make the following focused changes in ml_mscs_mrt_model_scoring.py:

- Do not require access to mer_wealth_dev.mer_wealth_normalized for this preliminary sample generation.
- Make normalized dimension table lookups and foreign key validations optional and disable them for the current sample execution.
- Reuse existing verified accountID, fundID, membernumber and fundjoindate mappings.
- Use YYYYMM as the provisional monthkey format for the sample, subject to confirmation against the actual dimension.
- Preserve all mandatory identifier, nullability, data type and uniqueness validations.
- Do not generate dummy identifiers or dummy predictions.

Persist the actual ML predictions in:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output_sample

Retain a separate smoke-test table under the same MLOps schema.

Also correct ScoringConfig to use the exact historical ground truth and temporal split tables used during the selected model training, with Delta versions 20 and 0 respectively.

Preserve all 15 STM columns, FRS risk bands, one primary churn driver and up to five additional SHAP-based churn drivers.

Document that normalized dimension compatibility validation is deferred until actual integration.

Do not retrain the model or modify any existing source tables.

Apply the required fixes and provide the updated Cell 2 configuration and instructions for rerunning the smoke test. Do not execute full TEST scoring yet.
