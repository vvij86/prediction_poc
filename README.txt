Follow the existing .github/copilot-instructions.md.

Implement the remaining mapping safety defect fix identified in your previous response.

Requirements:

1. Ensure missing or unresolved nullable source mappings are included in unverified_fields and block APPLY.

2. Distinguish unresolved_null caused by missing source mappings from legitimate NULL values produced by valid mappings.

3. Preserve legitimate NULL FUM values for the 290801 accounts without scoring-month valuations.

4. Preserve legitimate NULL additional churn driver values where applicable.

5. Inspect the actual candidate assembly and field provenance validation used by the APPLY path.

6. Add focused regression tests covering:
   - Missing nullable source column.
   - Unresolved source mapping.
   - Legitimate mapped NULL.
   - Valid FUM NULL.
   - Valid additional churn driver NULL.
   - APPLY rejection for unresolved mappings.
   - Dry-run write protection.

7. Generate a draft owner-evidence JSON template using the existing evidence contract.

   Include the actual validated runtime evidence and previously confirmed FRS decisions wherever supported.

   Leave genuine outstanding owner approval references clearly marked as pending.

   Do not fabricate approvals or mark the draft as approved.

8. Update README with the defect resolution, test results and remaining authorization requirements.

Do not change the model, features, SHAP logic, FUM calculation, output schema, destination table, MERGE grain or existing job structure.

Do not weaken existing persistence authorization controls.

Do not execute any database writes.

Run focused local tests using available dependencies.

Report:
- Exact files changed.
- Tests passed and failed.
- Whether the APPLY mapping safety defect is resolved.
- Minimum targeted Databricks validation required.
- Exact remaining owner evidence requirements.

Proceed with the code fix now. Do not provide another investigation-only response.
