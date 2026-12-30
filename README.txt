Fix the runtime task-value handoff failure in the existing
integrated Databricks feature preparation and batch scoring
workflow.

The current job contains:

Task 1: mrt_feature_preparation
Task 2: mrt_batch_scoring

Task 2 depends on successful completion of Task 1.

CONFIRMED RUNTIME RESULTS
=========================

Task 1 succeeded.

feature_mode=REUSE
snapshot_mode=MANUAL
scoring_date=2025-10-31
feature_delta_version=31
source_layer=LANDING
row_count=842259
distinct_account_count=842259
candidate_feature_count=92
duplicate_key_count=0
null_key_count=0
future_row_count=0
snapshot_status=VALIDATED
scoring_eligible=true
feature_write_performed=false

Task 2 failed in Cell 4, line 62:

_task_values.get(
    taskKey="mrt_feature_preparation",
    key="snapshot_status"
)

Error:

RuntimeError: Validated feature task values are
unavailable; scoring is blocked.

Cells 1-3 passed.
Cell 5 scoring execution was skipped.

CONFIRMED CODE REVIEW
=====================

The feature preparation notebook already constructs all
eight required task values:

snapshot_status
scoring_date
feature_delta_version
feature_table
feature_source_layer
eligible_account_count
monthkey
run_id

The producer and consumer key names match.

The producer currently executes:

for key, value in task_values.items():
    dbutils.jobs.taskValues.set(key=key, value=value)

The return value of set() is not checked.

The feature preparation execution finishes successfully
and prints the validated summary after this loop.

The exact runtime cause of the failed retrieval has not
yet been established.

REQUIRED TARGETED CHANGES
==========================

1. Inspect and improve task-value publication in:

   06_ml_mscs_mrt_feature_batch_job.ipynb

   Validate the publication result of each task value
   according to the supported Databricks API contract.

   In integrated workflow execution, unsuccessful task
   value publication must fail the task.

   Do not report successful publication merely because
   no exception was raised.

   Preserve standalone feature notebook execution,
   where workflow task-value publication is not required.

   If necessary, introduce a strict Boolean parameter
   feature_task_handoff_required with default false for
   standalone runs and true for integrated job runs.

2. Replace the direct dbutils.jobs.taskValues.get()
   retrieval logic in Cell 4 of:

   06_ml_mscs_mrt_batch_scoring_job.ipynb

   with explicit Databricks notebook widget parameters
   populated through dynamic upstream task references.

3. Use dedicated handoff parameters such as:

   handoff_snapshot_status
   handoff_scoring_date
   handoff_feature_delta_version
   handoff_feature_table
   handoff_feature_source_layer
   handoff_eligible_account_count
   handoff_monthkey
   handoff_run_id

   Follow existing parameter naming and parsing patterns.

4. When feature_task_handoff_enabled=true:

   Require all eight handoff values.

   Reject missing, blank, unresolved dynamic references
   and invalid parameter values.

   Preserve all existing snapshot status, feature table,
   date, version, source provenance, account count,
   monthkey and run ID validations.

   Use validated upstream date and Delta version for
   scoring.

   Reject conflicting supplied metadata.

   Do not silently fall back to BATCH_DEFAULTS.

   Do not introduce hardcoded or debug handoff values.

5. When feature_task_handoff_enabled=false:

   Preserve existing standalone scoring behaviour.

   Do not require upstream task values.

6. Preserve the existing feature_task_handoff_enabled
   strict Boolean validation.

7. Improve sanitized logging to show:

   - Task values successfully published.
   - Missing or unsuccessful publication key.
   - Task values received by scoring.
   - Validated feature snapshot metadata.
   - Effective scoring execution and write settings.

8. Suppress account-level sample records currently
   printed during automated base-population validation.

   Preserve aggregate validation summaries and existing
   manual development behaviour where appropriate.

9. Preserve all existing:

   Feature engineering logic.
   LANDING-based training configuration.
   NORMALIZED-based automated feature generation.
   PII decryption and validation.
   Existing persistent feature table.
   Model scoring logic.
   SHAP authorization.
   Snapshot registry and persistence safety.
   Output destination and write controls.

10. Add focused regression tests for:

    - Successful publication of all eight values.
    - Unsuccessful task-value publication.
    - Standalone feature execution.
    - Valid dynamic handoff.
    - Missing dynamic handoff parameter.
    - Unresolved dynamic reference.
    - Conflicting snapshot metadata.
    - Standalone batch scoring compatibility.

11. Run applicable local tests and Python/notebook
    syntax checks.

Do not install packages, deploy, execute Databricks jobs,
write tables, retrain models or rename files.

Do not perform unrelated refactoring.

FINAL DELIVERABLE
=================

Provide:

- Observed root cause or remaining uncertainty.
- Exact modified files.
- Local test results.
- Complete updated JSON parameters for Task 1.
- Complete updated JSON parameters for Task 2.

Use dynamic references in Task 2 of the form:

{{tasks.mrt_feature_preparation.values.snapshot_status}}

and corresponding references for all other handoff values.

Keep the first integrated retest configuration as:

REUSE + MANUAL + LANDING
2025-10-31
Delta version 31
PII decryption disabled
Feature writes disabled
SMOKE_TEST
smoke_limit=1000
DRY_RUN
Scoring writes disabled
Candidate SHAP disabled

Implement the targeted correction now.
