Follow .github/copilot-instructions.md and review
the existing batch pipeline files before editing.

Current status:
3-month XGBoost batch scoring and behavioural SHAP
integration passed DEV smoke tests on 10,000 accounts.
82 raw features, 546 encoded slots, zero unexpected
drivers, duplicate, missing or extra keys.

Implement the following:

1. Final output assembly matching the existing
   reference table's 15 columns, order and data types.

2. Reuse existing scoring, SHAP and metadata mappings.

3. Use provisional YYYYMM monthkey and configurable
   risk bands:
   High >= 0.70, Medium >= 0.40, otherwise Low.
   Map to At-Risk, Monitor and Stable respectively.

4. Calculate risk bands before score rounding.
   Preserve classification threshold 0.64.

5. Support optional output_catalog, output_schema
   and output_table overrides through BatchConfig
   and CLI arguments for Databricks job parameters.
   Retain environment-specific defaults.

6. Current DEV destination:
   mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput

7. Validate schema, mandatory fields, decimal ranges,
   unique keys, row counts and permitted destinations.

Keep unresolved historical mappings and business
approvals explicitly flagged. Do not fabricate values
or bypass approval and persistence blockers.

Preserve legacy scoring behaviour.
No model retraining. No new files. No database writes.
No automatic commits or deployments.

Implement minimal changes in existing files.
Run syntax checks and provide a concise change summary.
