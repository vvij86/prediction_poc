Proceed with Option 1 for DEV_PROVISIONAL, with the following clarifications:

- Do not automatically set all four unresolved fields to NULL.
- Inspect the existing batch scoring output, selected model threshold configuration and candidate SHAP implementation. Reuse actual generated risk bands and churn drivers wherever technically valid, labelling their mappings as provisional.
- Reuse existing retention category rules if available and technically valid.
- Use NULL only for genuinely unavailable fields that are nullable under the output contract. Do not fabricate values.
- Derive monthkey consistently from the requested scoring snapshot, not the current execution month.
- Verify the membernumber source, historical lineage and key integrity before persistence.
- Verify the intended meaning of ML Scoring Date and distinguish it from the feature snapshot date and audit execution timestamp.
- Preserve all 15 output columns and existing technical safeguards.
- Restrict DEV_PROVISIONAL persistence to the authorized, isolated mlchurnoutput_provisional_dev table.
- Preserve BUSINESS_RELEASE approval requirements.

Implement the minimum necessary changes now and provide the complete Databricks execution cell and post-write validation SQL.

If any mandatory key or technical mapping cannot be validated, report that specific blocker rather than inventing a value.

Do not repeat completed synthetic tests, retrain models, install dependencies or introduce additional frameworks.
