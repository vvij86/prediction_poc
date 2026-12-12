Follow .github/copilot-instructions.md.

Review the latest synchronized ml_mscs_mrt_model_scoring.py, existing feature engineering modules, training configuration and SHAP driver mapping logic.

Our objective is to retain all 72 model input features for prediction but display only meaningful behavioural churn drivers in the Power BI Behavioural Dashboard, controlled by a configurable flag behavioural_drivers_only.

1. Identify the exact 72 model input features.
2. Classify each feature as behavioural, financial, demographic or account profile based on its actual derivation.
3. Provide a mapping with technical feature name, category, current SHAP group, proposed business-friendly driver name and behavioural driver eligibility.
4. Exclude static profile attributes such as member_source, benefit_class, age and tenure from behavioural driver eligibility.
5. Identify ambiguous features requiring business confirmation. Do not assume unavailable engagement features are trained inputs.
6. Review current SHAP grouping, positive contribution filtering, ranking and driver selection logic.
7. Review how to introduce behavioural_drivers_only=True/False without affecting model predictions or existing all-feature driver selection.
8. Assess how to extend existing sample-level SHAP generation to the full 842,259 TEST accounts using bounded, memory-safe distributed processing. Current cluster: DBR 18 LTS ML, one r5.xlarge worker (32 GB, 4 cores), m5d.large driver (8 GB). Avoid collecting the full transformed dataset or SHAP matrix to the driver.
9. Propose a separate persistent full output table member_retention_churn_model_output while retaining the existing sample table and exact 15 STM columns.
10. Reuse the existing frozen trained model, historical inputs and TEST population. Preserve historical eligibility and point-in-time rules. Do not use AccountSummary.reportingDate for historical filtering or source ordering. Use exitDateRecorded and preserve fundJoinDate eligibility. FundJoinDate alone does not establish historical validity of mutable attributes.
11. Identify runtime compatibility risks and propose one lightweight end-to-end smoke test before full population execution.

Provide findings and a minimal implementation plan. Do not modify files, execute expensive jobs, retrain, tune or change the existing model, predictions, ground truth or feature engineering logic.
