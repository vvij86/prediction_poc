Confirmed. For DEV_PROVISIONAL, set ML Scoring Date to the requested scoring snapshot date (2025-10-31), not the current execution date. Use audit_load_timestamp for the actual execution timestamp.

Reuse the existing computed risk bands, retention categories and candidate SHAP churn drivers wherever technically valid. Record their mappings as provisional.

Complete the remaining output DataFrame wiring and membernumber source verification, then implement the agreed DEV_PROVISIONAL changes.

Preserve the selected model threshold of 0.64, existing risk-band logic, all technical validations, data access safeguards and BUSINESS_RELEASE controls.

Do not redesign existing components or request further confirmation for decisions already made.

Provide the modified file names, complete Databricks execution cell and post-write validation SQL.

Proceed with implementation now. Report only genuine unresolved technical or mandatory governance blockers.
