The actual FULL_WRITE + APPLY + DEV_PROVISIONAL execution successfully scored all 842,259 accounts and completed candidate SHAP processing in 572.527 seconds.

Results:

- Predicted churners: 68,346
- Predicted non-churners: 773,913
- Missing and extra scoring keys: 0
- Snapshot: 2025-10-31
- Feature Delta version: 31

However, persistence failed with:

ValueError: Snapshot keys require accountID, monthkey and as_of_date

Investigate the exact failing snapshot-key validation function and its caller. Trace the snapshot-key DataFrame through prepare_partial_output, final contract projection and persist_output.

Determine whether the original as_of_date was dropped or renamed, or whether accountID/monthkey mappings are missing.

Preserve the genuine source as_of_date in the internal snapshot-key validation DataFrame. Keep ML Scoring Date in the final persisted 15-column contract. Do not fabricate snapshot dates, remove snapshot-key checks, or add an unnecessary sixteenth destination column.

Fix the root cause with minimal changes.

Before asking me to rerun 842,259 records again, provide a lightweight synthetic integration test that exercises the corrected snapshot validation and persistence path without full scoring.

Check for any other remaining schema, configuration or function-signature mismatches along the entire APPLY path.

Do not retrain, regenerate features, repeat full dry runs, weaken evidence gates or modify BUSINESS_RELEASE safeguards. Also determine whether the completed scored output can be safely reused from the current session rather than recomputed.
