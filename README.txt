Cell 4 persist_output runtime test results:

- All five rejection checks passed.
- Initial insert: 3 inserted, 0 updated, status merged_and_validated, PASS.
- Same-month rerun: 0 inserted, 3 updated, status merged_and_validated, PASS.
- New-month scenario failed with RuntimeError: Post-merge verification failed; review committed table.
- Both synthetic tables were successfully cleaned up.

Inspect the actual persist_output() post-MERGE verification logic. Check whether it incorrectly compares the total historical table row count against the incoming snapshot row count instead of validating the relevant snapshot.

Confirm the exact root cause before modifying anything. Apply only the minimum necessary correction. Preserve historical data, duplicate checks, schema checks and all approval safeguards.

Ensure failed validations report the actual and expected values.

Do not introduce additional tests, files or unrelated refactoring. Do not run full-volume scoring or install dependencies.

Provide the exact modified file names so I can sync them and rerun Cell 4.
