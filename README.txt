Follow the existing .github/copilot-instructions.md strictly.

Continue from the current MRT implementation and existing conversation context. Review the existing implementation and README before making changes.

OBJECTIVE
=========
Complete the remaining ML batch output mapping and persistence-readiness implementation for the existing DEV provisional churn output table.

Do not restart completed investigations or redesign the existing ML pipeline.

1. COMPLETED RUNTIME VALIDATION
==============================

The following Databricks validations have already completed successfully.

Feature preparation:
- Feature mode: REUSE
- Snapshot mode: MANUAL
- Scoring date: 2025-10-31
- Feature Delta version: 31
- Source layer: LANDING
- Feature table: mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
- Base population: 842259
- Feature snapshot rows: 842259
- Distinct accounts: 842259
- Candidate feature count: 92
- Duplicate keys: 0
- Null keys: 0
- Future rows: 0
- Snapshot status: VALIDATED
- Scoring eligible: true
- Feature writing disabled
- PII decryption skipped as expected in REUSE mode

Batch scoring:
- Model: existing XGBoost temporal CV DEV candidate
- Prediction horizon: 3 months
- Classification threshold: 0.64
- Model input feature count: 82
- Fitted booster feature slots: 546
- Smoke test: 1000 accounts successfully scored
- Full dry run: 842259 accounts successfully scored
- Predicted churn accounts: 68346
- Predicted non-churn accounts: 773913
- Invalid scores: 0
- Missing keys: 0
- Extra keys: 0

Integrated candidate SHAP validation:
- Smoke test and full-population dry run completed.
- Full SHAP output rows: 842259
- Accounts with non-null primary churn driver: 842259
- Duplicate output key groups: 0
- Missing and extra output keys: 0
- Unexpected or unapproved driver outputs: 0
- Behavioural-only driver filtering passed.
- Prediction parity and SHAP additivity checks passed.
- Preserve the existing candidate-specific SHAP implementation.

Persistence dry-run evidence:
- Existing destination table found.
- Candidate rows: 842259
- Planned updates: 842259
- Planned inserts: 0
- No write performed.

These are user-supplied actual runtime results.
Do not claim that local tests reproduced these runtime results.

2. CONFIRMED BUSINESS REQUIREMENTS
==================================

The following requirements have been confirmed through FRS discussions and subsequent project decisions.

A. Prediction horizon

Use the existing 3-month candidate model.
Do not retrain or change the prediction horizon.

B. Risk bands - FR-ML-025

Use these FRS-defined initial thresholds:

High Risk:
    churn score >= 0.70

Medium Risk:
    churn score >= 0.40 and < 0.70

Low Risk:
    churn score < 0.40

Use the original unrounded model score for risk classification as the proposed implementation convention.

Keep score rounding separate from classification.
Add boundary tests, including values close to 0.40 and 0.70, and document possible displayed-score boundary differences.

The existing binary prediction threshold of 0.64 must remain unchanged.

Do not confuse the binary classification threshold with the business risk-band thresholds.

C. Retention category - FR-ML-028

High Risk   -> At Risk
Medium Risk -> Monitor
Low Risk    -> Retained

This mapping is confirmed.

Retained is a risk-derived category and must not be represented as a verified future retention outcome.

D. Churn drivers - FR-ML-026 / FR-ML-027

Reuse the successfully validated candidate-specific SHAP implementation.

Primary churn driver:
- Highest-ranked meaningful positive behavioural contribution.

Additional churn drivers:
- Further ranked meaningful positive behavioural contributions where available.

Reuse the existing driver registry, descriptions, grouping, filtering and deterministic ranking.

Do not introduce demographic, financial balance or ambiguous features as behavioural churn drivers.

Do not automatically approve pending driver descriptions or ambiguous features.

Preserve candidate SHAP technical validation evidence separately from individual business approval of driver descriptions.

E. Model version - FR-ML-029

Populate the actual model identity/version used for scoring.

Use the existing validated model lineage implementation.

Do not use a fabricated model version or legacy model identifier.

F. ML scoring - FR-ML-030

Persist account-level scoring results in the ML output table.

Power BI will consume the persisted output.
Power BI does not trigger model scoring.

3. OUTPUT GRAIN AND RERUN STRATEGY
==================================

Confirmed output grain:

    accountID + monthkey

One record per account per scoring month, irrespective of model version.

Monthkey format:
    YYYYMM as integer

Example:
    2025-10-31 -> 202510

The existing destination schema and MERGE grain must be retained.

Rerun strategy:
- Update matching accountID + monthkey records.
- Insert previously nonexistent accountID + monthkey records.
- Preserve records belonging to other months.
- Do not perform truncate, full overwrite or silent deletion.
- Prevent duplicate account-month records.
- Retain the actual model_version associated with each persisted prediction.

Support a controlled replacement of the model version for the same account-month when explicitly authorized under the existing persistence controls.

Do not add model_version to the MERGE key.

Do not silently bypass existing model, account, fund or identity conflict checks.

Distinguish an explicitly authorized model replacement from unexpected identity conflicts.

Preserve serialized execution and existing concurrency protections.

4. MEMBER NUMBER MAPPING
========================

The current output table still requires membernumber.

Business plans to remove this field from the final output table later. That future removal is outside the current scope.

For now:
- Use AccountSummary.memberNumber through the existing validated base population/account mapping.
- Reuse the existing configured LANDING AccountSummary source.
- Validate one unambiguous member mapping per account.
- Preserve integer type and required nullability.
- Do not introduce duplicate account records through joins.
- Do not substitute customerID for memberNumber.
- Do not use AccountSummary.reportingDate for historical filtering or ordering.

Previous runtime reconciliation found matching member mappings for all 842259 scored accounts.

Treat this as observed source reconciliation, not proof of original historical source availability.

5. FUM MAPPING - FINAL IMPLEMENTATION DECISION
=============================================

The user has delegated the technical FUM mapping decision.

Additional read-only SQL investigations have now completed.

Pinned feature snapshot:
    member_retention_features_v2
    VERSION AS OF 31
    as_of_date = 2025-10-31

Results:

Total accounts:                  842259
FUM available:                   551458
FUM missing:                     290801
FUM equal to zero:                     0
FUM negative:                          0
Investment value missing:        290801
No investment options:           290801
FUM missing but investment
value available:                      0

Total available FUM:
    46555150090.53

The existing feature snapshot contains:
- current_account_fum_amount
- total_investment_value_asof
- investment_option_count_asof

Additional source investigation of the 290801 missing FUM accounts:

Source:
mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_investments

Missing FUM reason:
- All valuation dates NULL:
  80981 accounts (27.85%)

- Future-dated valuations only, no dated history:
  46169 accounts (15.88%)

- Older valuations only, no valuation in scoring month:
  163651 accounts (56.28%)

Total:
    290801

The existing feature logic uses the latest applicable account valuation date within the scoring month.

The previous full-population reconciliation also reported:
- Numeric FUM matches: 551458
- Both FUM values NULL: 290801
- Numeric mismatches: 0
- Future-selected holdings: 0

FINAL TECHNICAL FUM DECISION:

Use current_account_fum_amount directly from the validated, pinned feature snapshot.

Map it to:
    current_account_fum_amount DECIMAL(16,2)

Requirements:
- Preserve NULL where a valid scoring-month valuation is unavailable.
- Preserve legitimate zero values if present in future snapshots.
- Do not replace missing FUM with zero.
- Do not use future valuation records.
- Do not carry forward older valuation records.
- Do not fall back to the current AccountSummary FUM.
- Do not substitute accountBalanceAtExit.
- Do not introduce another investment aggregation.
- Do not modify the existing feature engineering FUM calculation.
- Validate decimal conversion and detect overflow or invalid conversions.

All 290801 missing FUM accounts are explained by the observed source-date availability/coverage conditions.

The available FUM is approximately 65.47% by account coverage.
The missing FUM is approximately 34.53% by account coverage.

Document that Power BI FUM aggregation represents accounts with available valuations, not necessarily the complete portfolio exposure.

The aggregate DOUBLE sum above may differ slightly from the sum after account-level DECIMAL(16,2) conversion.

The source investigation uses currently available source records.
Do not fabricate historical provenance or claim that original historical source availability was independently proven.

No further FUM source investigation is required for this implementation scope.

6. CHURN PROBABILITY MAPPING
===========================

Persist the existing model score on the 0-to-1 scale.

Destination:
    churn_probability DECIMAL(9,2)

Examples:
    0.8234 -> 0.82
    0.5567 -> 0.56
    0.2451 -> 0.25

Use explicit, consistent decimal conversion.
Validate score range and conversion.

Do not multiply by 100.
Do not recalibrate or retrain the existing model.

The current candidate score must not be described as an independently calibrated probability unless calibration evidence exists.

7. DESTINATION TABLE AND SCHEMA
===============================

Existing destination:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

Preserve the existing 15-column output contract:

1.  accountID                  INT
2.  monthkey                   INT
3.  fundID                     INT
4.  membernumber               INT
5.  fundjoindate                DATE
6.  model_version              STRING
7.  ML Scoring Date             DATE
8.  churn_probability          DECIMAL(9,2)
9.  risk_band                  STRING
10. primary_churn_driver        STRING
11. additional_churn_drivers    STRING
12. retention_category          STRING
13. current_account_fum_amount  DECIMAL(16,2)
14. audit_load_timestamp        TIMESTAMP
15. audit_run_id                STRING

Check the actual existing schema and nullability contract in the repository before implementing.

Use the exact destination column names and order.

ML Scoring Date must be the validated snapshot/scoring date:
    2025-10-31 for the current run.

Do not use current_date() as the scoring date.

audit_load_timestamp:
    Actual execution/load timestamp.

audit_run_id:
    Actual traceable execution identifier.

fundID and fundjoindate:
    Reuse existing validated base-population mappings.
    Preserve source identity and validate data types.

Do not create a new output table or alter the existing destination schema.

8. FIX PERSISTENCE-READINESS METADATA PROPAGATION
================================================

The previous investigation identified a technical issue in the readiness diagnostic OutputConfig construction in:

05_ml_mscs_mrt_batch_execution.py

The scoring execution and feature-task handoff contain validated runtime metadata, but some values were not propagated correctly into the persistence-readiness diagnostic.

Inspect the existing implementation and fix the actual propagation path.

Populate the readiness configuration from validated runtime values, including where applicable:

- Execution mode
- Actual input scope
- Full-population versus sample status
- Validated scoring date
- Validated monthkey
- Actual resolved feature Delta version
- Expected eligible account count
- Actual scored account count
- Feature table identity
- Relevant handoff metadata
- Existing persistence mode and scope
- Existing write-enabled controls

Do not hardcode 2025-10-31, 202510, 31 or 842259 into reusable production logic.

These are current validation-run values only.

A smoke test must never be represented as full-population evidence.

Continue to validate matching date, feature version, population coverage and source identity.

Do not convert successful technical validation into fabricated owner evidence or approvals.

Keep real runtime evidence, FRS confirmations, user-directed implementation decisions, and formal owner authorization separate.

9. EXISTING PERSISTENCE CONTROLS
================================

Reuse the existing persistence implementation and controlled MERGE path.

Review the remaining blockers and resolve technical issues supported by the confirmed requirements and actual runtime evidence.

Do not leave confirmed implementation mappings unnecessarily marked as undecided.

However:
- Preserve existing authorization controls.
- Preserve evidence validation.
- Preserve draft evidence rejection for APPLY.
- Preserve destination access checks.
- Preserve historical provenance limitations.
- Preserve full-population coverage validation.
- Preserve schema and identity conflict checks.
- Preserve write-disabled behaviour for dry runs.
- Do not fabricate approval references.
- Do not automatically convert draft evidence into owner-approved evidence.

The user has authorized proceeding with the DEV implementation decisions above.

Actual destination-write authorization and final access configuration will be considered separately, before APPLY execution.

Do not execute a persistent write in this task.

10. EXISTING AUTOMATED JOB
==========================

Preserve the existing two-task workflow:

Job:
    job_mscs_mrt_batch_scoring_3month_dev

Task 1:
    mrt_feature_preparation

Task 2:
    mrt_batch_scoring

Task 2 depends on Task 1.

Preserve the existing dynamic task-value handoff for:

- snapshot_status
- scoring_date
- feature_delta_version
- feature_table
- feature_source_layer
- eligible_account_count
- monthkey
- run_id

Do not replace dynamic task-value handoff with hardcoded runtime values.

Preserve the existing Databricks ML runtime, model artifact and cluster configuration.

11. TESTING REQUIREMENTS
========================

Add or update focused local tests for:

- FRS risk-band boundaries.
- Retention category mapping.
- Separation of binary threshold and risk thresholds.
- Decimal score conversion.
- FUM null preservation.
- FUM decimal conversion and overflow detection.
- Monthkey derivation.
- Member mapping uniqueness and identity validation.
- Exact 15-column destination projection.
- Actual model version lineage.
- Actual runtime metadata propagation.
- Full-population versus smoke-test distinction.
- Missing/conflicting handoff metadata.
- Feature Delta version pin validation.
- Existing destination MERGE grain.
- Same-month rerun behaviour.
- Controlled model-version replacement.
- Preservation of other months.
- Dry-run write protection.
- Draft evidence rejection.
- Missing authorization rejection.

Run existing relevant local regression tests using the dependencies already available.

Do not install additional packages.

Report tests that could not be executed locally.

12. SCOPE RESTRICTIONS
====================

Do NOT:

- Retrain the model.
- Change the selected candidate model.
- Change the 3-month prediction horizon.
- Change the 0.64 binary classification threshold.
- Redesign SHAP.
- Change feature engineering calculations.
- Rebuild the existing feature snapshot.
- Enable NORMALIZED/SILVER source processing.
- Change PII decryption.
- Change cluster configuration.
- Install dependencies.
- Rename project files.
- Implement Sai's naming-convention changes yet.
- Create new Databricks jobs.
- Create new destination tables.
- Change the serving endpoint.
- Register a new model.
- Execute actual database writes.
- Commit, push or deploy changes automatically.

Keep the code changes minimal and focused on output mapping and persistence readiness.

13. DOCUMENTATION
=================

Update the existing README with:

- Confirmed FRS requirements.
- Confirmed output mapping.
- Confirmed account-month grain.
- Confirmed rerun strategy.
- Member number mapping decision.
- Final FUM mapping decision.
- SQL investigation results and missing-FUM explanation.
- Existing successful smoke and full dry-run results.
- Existing successful integrated SHAP validation results.
- Persistence-readiness metadata fix.
- Local test results.
- Remaining genuine authorization or technical blockers.
- Historical provenance and calibration limitations.

Avoid creating unnecessary additional documentation files.

14. EXPECTED FINAL RESPONSE
==========================

After implementing the changes, provide:

A. Files changed and purpose of each change.

B. Summary of implemented output mappings.

C. Local test results:
   - Passed
   - Failed
   - Skipped
   - Not executable locally

D. Updated persistence-readiness blocker matrix:
   - Resolved
   - Requires runtime verification
   - Requires actual owner evidence/authorization
   - Deferred to final destination configuration

E. Exact Databricks Task 1 and Task 2 JSON parameters for the next required non-writing validation.

Retain the current scoring date, pinned feature Delta version, existing model, destination table and dynamic task-value handoff.

For the next validation:
    persistence_mode = DRY_RUN
    write_enabled = false

Recommend the minimum runtime validation necessary based on the actual changes.

F. Clearly identify what must still be completed before the first authorized DEV APPLY run.

Do not claim that the ML output table has been loaded until an actual authorized write and post-write verification have succeeded.

Proceed with the implementation now, rather than providing only a proposal or updating only the README.
