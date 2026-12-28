We have already successfully completed the full-volume dry run and all seven synthetic MERGE runtime validation checks. Avoid repeating expensive executions unnecessarily.

We are currently working in the DEV environment.

Please focus on the remaining technical blockers:

1. Inspect the business approval evidence requirements. Explain which approvals are required, why they are required, and the exact expected evidence file format.
2. Identify the source columns and existing business logic for the five unverified output mappings. Reuse existing approved mappings wherever available. Do not introduce assumptions.
3. Prepare lightweight Databricks runtime validation code for the actual persist_output() function using a separate synthetic DEV test table.
4. Verify whether FULL_WRITE supports the complete scoring-to-persistence workflow or whether additional implementation is required.
5. Preserve existing approval gates and production safeguards. Do not fabricate approval evidence.
6. Do not write to the actual mlchurnoutput table.
7. Avoid model retraining, full-volume scoring, unnecessary refactoring and local dependency installation.

Provide the exact Databricks cells required to resolve these technical blockers, and separately list any decisions genuinely requiring business approval.
