DEV batch scoring and full-volume persistence have completed for snapshot 2025-10-31 using feature Delta version 31.

Actual persisted destination:
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

SQL validation confirmed:
- Total records: 842259
- Unique accounts: 842259
- Duplicate records: 0
- Monthkey: 202510

However, the execution failed with:
RuntimeError: Destination changed during post-merge verification.

Delta transaction history confirms:
- Version 0: CREATE TABLE
- Version 1: MERGE
- Version 2: Automatic OPTIMIZE, 13 seconds after MERGE.

Investigate and fix the following issues:

1. Destination table consistency
- Investigate why a different table name appeared in the execution error.
- Ensure table creation, MERGE, DESCRIBE HISTORY, pre/post-MERGE validation, audit logging and exception messages consistently use the resolved runtime destination.
- Check for hardcoded table names and incorrect fallback to the default destination.
- Preserve configurable destination parameters and the existing allowlist.

2. Post-MERGE verification
- Identify the exact MERGE commit associated with the current execution and capture its actual operation metrics.
- Investigate the destination version mismatch caused by subsequent automatic OPTIMIZE.
- Safely accommodate subsequent OPTIMIZE operations only after verifying that logical data remains unchanged through version-pinned comparisons.
- Continue detecting and blocking genuine concurrent data modifications.
- Do not simply remove the version check or disable automatic optimization.

3. Persistence and rerun safeguards
- Preserve MERGE using accountID + monthkey.
- Preserve historical monthly records.
- Ensure same-month reruns update existing records without creating duplicates.
- Retain schema, mandatory field, population coverage, pinned feature version and authorization validations.
- Preserve the separation between provisional DEV output and business-approved final output.

4. Validation and code quality
- Make only necessary changes to existing files.
- Verify module-level function definitions, signatures, return contracts, imports and all callers across the batch modules.
- Run syntax and static compatibility checks.
- Report the root cause, exact modified files, runtime limitations and complete execution arguments for same-month RERUN_VALIDATION.

Do not drop, truncate, recreate or modify the existing provisional output table. Do not modify the Power BI sample table, retrain the model, create unnecessary files, fabricate approval evidence or execute any database writes.

Follow the existing repository instructions.
