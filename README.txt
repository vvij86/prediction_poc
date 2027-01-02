Follow the existing .github/copilot-instructions.md.

The mapping safety defect fix is completed and all 26 focused local tests passed.

Generate a standalone, read-only Databricks validation cell using the existing candidate assembly and mapping safety validation functions.

Use the existing pinned feature snapshot:
- Table: mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
- Delta version: 31
- Scoring date: 2025-10-31

Perform targeted validation for:

1. Valid source mappings with legitimate NULL FUM.
2. Valid source mappings with non-null FUM.
3. Valid NULL additional churn drivers.
4. Intentionally missing a nullable source column from a test DataFrame and verifying that the actual APPLY mapping gate rejects it.
5. Confirm that unresolved mappings are included in unverified_fields.
6. Confirm that the original candidate DataFrame and source snapshot remain unchanged.

Use a small representative sample containing both null and non-null FUM values.

Use existing production validation functions rather than duplicating their logic.

Do not run full-population model scoring or SHAP unnecessarily.

Do not modify real source tables or destination tables.

Keep all persistence and feature writes disabled.

Return one copy-paste-ready Databricks cell with clear PASS/FAIL output for each test.

Do not make further production code changes unless this targeted validation identifies a genuine defect.
