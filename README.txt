Investigate and fix the persistence_scope configuration
propagation issue in the Databricks batch scoring pipeline.

Current notebook:
06_ml_mscs_mrt_batch_scoring_job

Current job:
job_mscs_mrt_batch_scoring_3month_dev

The job fails during FULL_DRY_RUN with the following error:

ValueError: mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
is restricted to DEV_PROVISIONAL scope;
BUSINESS_RELEASE may not write to it.

The notebook Cell 3 defaults have already been verified:

environment = DEV
execution_mode = FULL_DRY_RUN
snapshot_mode = MANUAL
scoring_date = 2025-10-31
feature_delta_version = 31
persistence_mode = DRY_RUN
persistence_scope = DEV_PROVISIONAL
write_enabled = false
output_table = mlchurnoutput_provisional_dev

Cell 4 parameter validation completes successfully.

Cell 5 explicitly passes both CLI arguments:

"--persistence-mode", P["persistence_mode"],
"--persistence-scope", P["persistence_scope"],

However, the backend destination validation appears to
receive BUSINESS_RELEASE instead of DEV_PROVISIONAL.

REQUIREMENTS:

1. Review the following existing modules:

   - ml_mscs_mrt_config.py
   - 03_ml_mscs_mrt_batch_output.py
   - 05_ml_mscs_mrt_batch_execution.py

2. Trace persistence_scope throughout the complete
   execution flow:

   Notebook parameters
   -> CLI argument parsing
   -> BatchConfig
   -> OutputConfig
   -> inspect_output
   -> persistence planning
   -> persist_output
   -> _validate_target

3. Inspect every OutputConfig constructor, especially
   within the FULL_DRY_RUN execution branch.

   Check whether persistence_scope is omitted or
   overwritten, causing it to fall back to the default
   BUSINESS_RELEASE scope.

   Also consider whether a job parameter override could
   explain the mismatch. Do not assume the root cause
   without confirming it from the available evidence.

4. If a backend propagation issue is confirmed,
   implement the minimum necessary fix to consistently
   propagate the resolved persistence_scope across:

   - SMOKE_TEST
   - FULL_DRY_RUN
   - FULL_WRITE
   - RERUN_VALIDATION

5. Ensure that FULL_DRY_RUN with DEV_PROVISIONAL:

   - Supports the existing provisional destination.
   - Scores the complete eligible population.
   - Performs independent population coverage validation.
   - Reports planned inserts and updates.
   - Does not perform any database writes.

6. Ensure FULL_WRITE with DEV_PROVISIONAL continues
   to support MERGE into the existing non-empty
   provisional destination using accountID + monthkey.

7. Preserve all existing safeguards:

   - Destination allowlist
   - DEV_PROVISIONAL scope restriction
   - BUSINESS_RELEASE authorization
   - Owner-reviewed evidence validation
   - Schema and mandatory-field validation
   - Independent population coverage validation
   - Pinned Delta version validation
   - Model-version validation
   - Historical month preservation
   - Duplicate-key prevention
   - Automatic OPTIMIZE handling
   - Explicit write-enabled and APPLY gates

8. Run syntax checks and relevant non-writing tests.
   Verify that the resolved scope is correctly propagated
   through the affected execution paths.

STRICT RESTRICTIONS:

- Do not modify any notebook cells.
- Do not recreate the notebook.
- Do not hardcode DEV_PROVISIONAL in the backend.
- Do not weaken or remove destination validation.
- Do not modify evidence or approval files.
- Do not change the MERGE logic.
- Do not perform unrelated refactoring.
- Do not retrain the model.
- Do not execute full scoring.
- Do not perform database writes.
- Do not create, truncate, drop or overwrite tables.

EXPECTED DELIVERABLE:

1. Exact root cause with file names and line numbers.
2. List of modified Python files.
3. Explanation of the minimal fix.
4. Static and non-writing test results.
5. Confirmation that the existing five-cell notebook
   requires no changes, or an explanation if this
   cannot be confirmed.
6. Confirmation that FULL_DRY_RUN can be retested
   using the existing job parameters.
7. Clearly identify any remaining runtime validation
   requirements.
