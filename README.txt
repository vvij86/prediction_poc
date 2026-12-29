Review the existing batch scoring implementation, specifically:

1. ml_mscs_mrt_config.py
2. 03_ml_mscs_mrt_batch_output.py
3. 04_ml_mscs_mrt_batch_validation.py
4. 05_ml_mscs_mrt_batch_execution.py

We have created a new Databricks notebook:
06_ml_mscs_mrt_batch_scoring_job

The notebook smoke test completed successfully.

The existing DEV provisional destination is:
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

It already contains 842,259 unique account records for
monthkey 202510, with zero duplicates.

I now want to test actual database updates through a
Databricks scheduled job using the same scoring snapshot
(2025-10-31) and pinned feature Delta version 31.

Please verify:

1. Is RERUN_VALIDATION genuinely supported by the CLI parser,
   BatchConfig, execution flow and persistence logic?

2. If not, can FULL_WRITE + APPLY + write_enabled=true
   safely perform a same-month MERGE against the existing
   non-empty destination table?

3. Is the MERGE condition accountID + monthkey, ensuring
   existing records are updated without creating duplicates?

4. Does the existing implementation preserve all other
   historical months?

5. Is the automatic OPTIMIZE-related post-MERGE verification
   fix compatible with the proposed execution mode?

6. Confirm that all existing owner-review, evidence,
   population coverage, schema validation, destination
   allowlist and DEV_PROVISIONAL safeguards remain intact.

7. Provide the exact job parameter JSON required to perform
   the same-month update against the existing provisional
   destination.

Inspect the actual source code and trace the execution flow.
Do not assume that a mode is supported merely because it
appears in the notebook.

Do not modify any files.
Do not retrain the model.
Do not execute scoring.
Do not perform database writes.
Do not truncate, drop or recreate any table.

Return your findings and recommended job parameters only.
