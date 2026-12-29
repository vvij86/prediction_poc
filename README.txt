Based on your latest source code review, proceed with
the following minimal changes only.

1. Verify the actual PERMITTED_OUTPUT_DESTINATIONS entries
   in ml_mscs_mrt_config.py and
   03_ml_mscs_mrt_batch_output.py.

   Confirm that the following destination is permitted
   exclusively under the DEV_PROVISIONAL scope:

   mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

   If already correctly configured, do not modify it.
   If missing, correct only the scoped provisional
   destination validation without weakening the allowlist.

2. Reuse the existing independent population coverage
   validation currently executed under FULL_DRY_RUN
   in the FULL_WRITE and RERUN_VALIDATION execution
   paths before any database write.

   Do not duplicate the validation implementation.
   Abort before persistence if population validation fails.

3. Preserve FULL_WRITE MERGE behaviour:
   - Existing accountID + monthkey: UPDATE
   - New accountID + monthkey: INSERT
   - Other historical months: unchanged
   - No duplicate keys
   - No destructive overwrite or deletion

4. Preserve the existing automatic OPTIMIZE handling,
   pinned Delta version validation, schema checks,
   model-version checks, owner-review evidence checks,
   authorization gates and BUSINESS_RELEASE restrictions.

5. Verify that the new notebook
   06_ml_mscs_mrt_batch_scoring_job requires no changes
   to support the FULL_WRITE execution mode.

6. Run static checks and relevant non-writing tests.
   Report the exact modified files and changes.

Do not modify the notebook cells.
Do not change the model or retrain.
Do not execute full scoring.
Do not write to any database table.
Do not create, truncate or drop any table.
Do not perform unrelated refactoring.
