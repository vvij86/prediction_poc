Follow the existing .github/copilot-instructions.md.

Continue the existing MRT automated monthly feature
preparation and batch scoring implementation.

Our immediate priority is safe automated persistence of
batch scoring results into the existing DEV provisional
ML output table.

Do not rename any existing files at this stage.
File renaming and post-renaming regression testing will
be performed separately.

==================================================
PART 1 - DOCUMENT COMPLETED VALIDATION EVIDENCE
==================================================

Update the existing README.md with the following confirmed
Databricks runtime findings.

Historical snapshot: 2025-10-31.

Existing automated LANDING workflow:
- Feature preparation and batch scoring integration passed.
- Smoke test passed for 1000 accounts.
- Full dry run passed for 842259 accounts.
- Feature snapshot Delta version: 31.
- Both automated dry-run tests completed without persistence.

NORMALIZED validation evidence:
- LANDING and NORMALIZED eligible base population:
  842259 accounts each.
- Zero differing base account context rows in the previous
  full comparison.
- Required contribution history comparison:
  2023-11-01 to 2025-10-31.
- All 24 monthly monetary totals matched exactly.
- Both layers contain 10974357 non-zero inflow transactions.
- Zero non-zero transaction-group mismatches.
- Duplicate transaction multiplicity preserved.
- LANDING contains 49 additional zero-amount transactions,
  excluded by the existing positive-amount feature filter.

PII decryption:
- Sai's existing framework executed successfully.
- Total records before and after: 18417692.
- Null counts before and after: 962175.
- Empty values: 0.
- Non-target column multiset preservation passed.
- Intended execution identity matched.

Contribution feature validation:
- 22 contribution features compared.
- Grouped classification comparison processed
  10520723 records per source.
- Zero classification mismatched groups.
- Zero mismatched classification buckets.
- Zero numerical differences above 0.000001.
- Zero null feature mismatches.
- Exact numerical differences are consistent with
  floating-point precision.

Document the distinction between successful runtime
execution, diagnostic evidence and formal readiness.

Do not claim approved numeric tolerance, globally unique
transaction keys, individual plaintext correctness,
historical completeness or production readiness.

Official NORMALIZED web source is currently empty.
The existing temporary LANDING web source is profiled,
but its NORMALIZED DEV preview authorization remains
a separate control.

Keep all existing readiness flags unchanged.

==================================================
PART 2 - AUTOMATED ML OUTPUT PERSISTENCE REVIEW
==================================================

Existing integrated Databricks job:

job_mscs_mrt_batch_scoring_3month_dev

Existing tasks:
1. mrt_feature_preparation
2. mrt_batch_scoring

Preserve the existing two-task architecture and task-value
handoff implementation.

Existing feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Existing DEV provisional output table:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

The destination table already exists and contains
842259 records.

Confirmed destination schema:

accountID                     INT
monthkey                      INT
fundID                        INT
membernumber                  INT
fundjoindate                  DATE
model_version                 STRING
ML Scoring Date               DATE
churn_probability             DECIMAL(9,2)
risk_band                     STRING
primary_churn_driver          STRING
additional_churn_drivers      STRING
retention_category            STRING
current_account_fum_amount    DECIMAL(16,2)
audit_load_timestamp          TIMESTAMP
audit_run_id                  STRING

Review the existing batch scoring notebook, scoring
execution module, output mapping, SHAP implementation,
persistence utilities, configuration and tests.

Specifically investigate why the integrated dry run
reported scoring_passed_output_blocked.

Identify:
- Existing technical mappings that are ready.
- Unresolved output field mappings.
- Existing business approval requirements.
- Existing provisional DEV persistence capability.
- Existing SHAP driver generation capability.
- Existing write authorization controls.
- Existing output grain and duplicate prevention rules.
- Existing full-write and rerun behaviour.

Reuse existing implementations wherever possible.

Do not introduce arbitrary risk thresholds, retention
categories, SHAP driver descriptions, monthkey mappings,
score calibration or placeholder values.

Preserve the existing unrounded model score for model
classification and threshold evaluation.

Review the approved destination decimal conversion
separately from model inference.

==================================================
PART 3 - CONTROLLED AUTOMATED WRITE PREPARATION
==================================================

Prepare the existing automated batch scoring task for
a controlled, authorized DEV persistence test.

Initially use the existing validated LANDING snapshot:

feature_mode = REUSE
snapshot_mode = MANUAL
scoring_date = 2025-10-31
feature_delta_version = 31

Use the existing 3-month XGBoost candidate model.

Do not change the trained model, training pipeline,
feature definitions or scoring semantics.

Do not switch the workflow to NORMALIZED yet.

Requirements:

1. Preserve SMOKE_TEST and FULL_DRY_RUN as non-writing
   modes.

2. Reuse the existing full-write mode and explicit write
   authorization controls.

3. Do not bypass any output mapping, approval,
   readiness or persistence gates.

4. Validate all 15 destination columns, datatypes,
   required mappings and output grain before persistence.

5. Validate expected full population coverage for the
   pinned snapshot.

6. Prevent duplicate monthly output on repeated runs.

7. Inspect and document the existing rerun strategy.
   Do not assume an account/month or model-version key
   without verifying its approved business grain.

8. Preserve unrelated historical scoring months and
   existing output records until an authorized replacement
   strategy is confirmed.

9. Keep candidate SHAP and driver mapping requirements
   explicit. Do not fabricate missing drivers.

10. Provide aggregate post-write verification queries for:
    - Row counts
    - Distinct account counts
    - Duplicate output keys
    - Null required fields
    - Scoring date and monthkey
    - Model version
    - Score distribution
    - Risk band distribution
    - SHAP driver coverage
    - Audit run lineage

11. Keep all write controls disabled by default.

12. No table creation, deletion, truncation, overwrite,
    registry changes, live deployments, job execution
    or actual Databricks writes during this Copilot task.

13. If unresolved mandatory business approvals prevent
    persistence, report them explicitly instead of
    bypassing them.

14. Make only necessary, targeted code changes supported
    by the existing approved design.

15. Run relevant local regression tests and syntax checks.

==================================================
EXPECTED DELIVERABLES
==================================================

1. Updated README validation evidence.
2. Existing persistence implementation assessment.
3. Exact unresolved persistence blockers.
4. Exact files modified, if any.
5. Recommended controlled DEV write sequence.
6. Exact Task 1 and Task 2 parameter JSON for:
   - Integrated SMOKE_TEST
   - Integrated FULL_DRY_RUN
   - Authorized integrated full-write test,
     if supported and prerequisites are met.
7. Required business or technical approvals.
8. Post-write SQL verification queries.
9. Local regression test results.

Do not enable writes or claim automated persistence
success until actual authorized Databricks runtime
execution and output verification are completed.

Keep the implementation minimal.

Additional SQL validation evidence:

Target table:
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

Existing table contains 15 columns.

Scoring date: 2025-10-31
Monthkey: 202510
Total records: 842259
Distinct accounts: 842259
Distinct audit runs: 1
Duplicate account records: 0
Null account IDs: 0
Null churn probabilities: 0
Null primary churn drivers: 0
Minimum probability: 0.00
Maximum probability: 0.99
Existing load date: 2026-12-29

Document this baseline in the existing README.

The target table already contains output for the
same scoring snapshot. Therefore, do not blindly
append records, truncate the table or overwrite
the entire table.

Review the existing persistence implementation
and propose a safe, repeatable snapshot-level
write strategy, subject to existing approvals.

Preserve all existing readiness and security gates.
Do not execute any database write, job or deployment
at this stage.

Do not rename any files.
