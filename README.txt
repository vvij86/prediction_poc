Continue from the existing Phase 1 automated feature
engineering and PII integration implementation.

Resolve the four actionable FAIL findings identified in
your latest read-only integration and regression review.

Read and follow the existing project and notebook-specific
copilot-instructions.md.

Preserve all existing Phase 1 implementation work and
unrelated user changes.

Do not recreate the pipeline or perform Phase 2 refactoring.


1. EXISTING WORKING BASELINE
============================

The existing standalone batch scoring pipeline has already
successfully completed FULL_DRY_RUN and FULL_WRITE in
Databricks DEV.

Previously validated scoring snapshot:

- Scoring date: 2025-10-31
- Feature Delta version: 31
- Monthkey: 202510
- Total output records: 842259
- Unique accounts: 842259
- Duplicate records: 0

Existing persistent feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Existing DEV provisional scoring output table:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

The Phase 1 automated feature engineering and PII
integration implementation has passed 15 local tests,
Python syntax checks and notebook JSON/code validation.

Live Databricks validation of the new implementation
has not yet been performed.

Preserve the previously successful standalone scoring
behaviour and existing output authorization controls.


2. FINAL SOURCE LAYER ARCHITECTURE
==================================

The agreed architecture is:

LANDING / BRONZE:

- Existing historical feature engineering.
- Historical snapshot generation for model training.
- Ground truth and target label generation.
- Model training and retraining.
- Model tuning and evaluation.
- Existing model development activities.

NORMALIZED / SILVER:

- Automated monthly feature preparation for scoring.
- Manual generation of new scoring feature snapshots.
- Required PII decryption during feature generation.
- Operational scoring feature validation.

MLOPS:

- Existing persistent feature table.
- Validated monthly feature snapshots.
- Snapshot registry metadata.
- Existing ML model artifacts and registry integration.
- DEV provisional scoring output.

GOLD / CONSUMPTION:

- Existing approved business ML output destination.
- Downstream Power BI consumption after authorization.

IMPORTANT:

Do not migrate the existing model training or retraining
pipeline to NORMALIZED sources.

Do not globally replace LANDING source mappings.

Do not change existing model development defaults.

Only the new automated scoring feature generation path
must use NORMALIZED source tables.

Preserve existing historical and model development
functionality.


3. SOURCE LAYER CONFIGURATION AND PROPAGATION
=============================================

Fix the source-layer propagation issue identified in
the latest integration review.

Centralize static source table mappings in:

ml_mscs_mrt_config.py

Maintain distinct source configurations for:

- Existing LANDING-based feature engineering.
- New NORMALIZED-based scoring feature engineering.

Conceptually:

TRAINING_SOURCE_LAYER = "LANDING"

SCORING_FEATURE_SOURCE_LAYER = "NORMALIZED"

Use existing configuration structures and accepted
source-layer identifiers rather than introducing
unnecessary duplicate constants.

Inspect whether the actual existing legacy source-layer
identifier is LANDING, BRONZE or an existing alias.

Reuse the same feature calculation logic for both
source configurations.

Do not maintain duplicate copies of contribution,
rollover, investment, insurance, campaign, helpline,
web engagement or other feature engineering logic.

All automated scoring feature source tables must be
resolved from the approved normalized mappings under:

mer_wealth_dev.mer_wealth_normalized

Do not infer source column mappings solely from table
names.

Identify remaining mappings requiring Databricks schema
verification.

Do not silently fall back to LANDING or temporary source
tables when NORMALIZED is selected.

Ensure the selected source context is correctly applied
through feature generation, source resolution, base
population construction and population validation.

Avoid global source-context changes that could affect
existing training or other independent executions.


4. HISTORICAL SNAPSHOT REUSE
============================

The existing historical feature snapshot:

scoring_date=2025-10-31
feature_delta_version=31

was generated using legacy landing source data.

For MANUAL + REUSE:

- Read the explicitly pinned feature Delta version.
- Use the requested scoring date.
- Do not regenerate features.
- Do not rewrite existing feature snapshots.
- Apply the correct original source context during
  base-population and coverage validation.
- Use the verified existing LANDING or BRONZE identifier
  for historical snapshots generated from landing data.

For newly generated normalized snapshots:

- Preserve NORMALIZED source provenance.
- Apply the original normalized source context during
  future REUSE validation.
- Reject conflicting known source provenance.
- Do not silently switch to another source layer.

Inspect whether existing snapshot metadata is sufficient
to preserve and validate source provenance.

Use the existing registry or metadata conventions where
possible.

If a registry schema change is required, report the exact
proposed change for separate approval.

Do not execute registry DDL or introduce unnecessary
persistent tables.

All REUSE modes must continue to work without:

- PII framework initialization.
- Secret scope access.
- PII decryption.
- Feature regeneration.
- Feature persistence.

PII must remain skipped in REUSE regardless of the flag.


5. FEATURE PERSISTENCE AND PUBLICATION SAFETY
=============================================

Fix the post-write failure and premature registry
publication issues identified in the integration review.

Current observed problems:

- A feature-table MERGE can complete before commit
  identification or post-write validation fails.
- A feature snapshot may remain physically written
  after a subsequent failure.
- A PUBLISHED registry entry may be written before
  all required verification is completed.

Implement safe publication behaviour:

A. Before feature persistence

- Complete all possible feature, source, schema,
  population and PII validations.
- Verify write authorization.
- Verify snapshot replacement authorization.
- Preserve existing feature grains and keys.
- Abort before persistence if any mandatory validation
  fails.

B. During feature persistence

- Continue using the existing feature table.
- Persist only the intended monthly snapshot.
- Preserve other historical snapshots.
- Preserve existing snapshot-scoped MERGE or supported
  persistence behaviour.
- Identify the exact Delta commit associated with
  the current run.
- Do not assume that the latest Delta version belongs
  to the current run.

C. After feature persistence

- Read and validate the exact committed Delta version.
- Verify the requested snapshot date.
- Verify required schema, record count, account
  population and uniqueness.
- Complete required persisted-data validation before
  making the snapshot eligible for publication.

D. Snapshot registry publication

- Do not publish a PUBLISHED registry entry before
  persisted feature validation succeeds.
- Ensure registry publication identifies the exact
  validated feature Delta version and scoring date.
- Preserve previously validated registry entries.
- Use the existing registry design wherever possible.
- Verify the published metadata before returning a
  successful downstream handoff.

E. Failure handling

If a post-write failure occurs:

- Fail the feature preparation task.
- Do not publish successful downstream task values.
- Do not silently make the failed snapshot eligible
  for AUTO scoring.
- Prevent known failed or unvalidated newly generated
  snapshots from being reused as validated snapshots.
- Report the affected scoring date, execution run ID,
  commit version if known, and sanitized failure reason.
- Provide controlled recovery instructions.

If registry publication may have committed before a
subsequent failure, identify and handle the affected
run safely using the existing registry design.

Do not invalidate unrelated or previously successful
registry entries.

Do not implement automatic full-table RESTORE, DELETE,
TRUNCATE or other destructive rollback operations.

Do not claim atomicity across feature and registry
writes if the implementation cannot guarantee it.

Document any residual failure scenarios and required
controlled recovery procedures.


6. PRESERVE EXISTING FEATURE TABLE
==================================

Continue using:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Do not create a new permanent feature table.

Preserve existing monthly historical snapshots and
existing account-level feature grain.

Ensure:

- A new monthly snapshot can be added when authorized.
- An existing snapshot cannot be replaced without
  explicit replacement authorization.
- Existing historical training snapshots are protected.
- Unrelated months are not modified.
- Feature previews never write feature data.
- Generated features are not published as scoring-ready
  until persistence and validation succeed.

Preserve:

feature_write_enabled

replace_existing_snapshot

Existing Delta version pinning and snapshot registry
behaviour must remain compatible.


7. PII INTEGRATION AND VALIDATION
=================================

Preserve the existing PII integration implementation.

Sai's supplied framework is available under:

notebook/pii_framework/

Do not modify, rename or duplicate the supplied
framework files.

Reuse the existing approved decrypt_table API.

Only the following normalized source column requires
decryption in this implementation:

Source table:

mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow

Column:

inflowSourceDescription

Preserve the existing configurable flag:

pii_decryption_enabled

Its default must remain false.

Preserve the existing configuration and secret-reference
handling.

The current secret scope permission is unavailable:

mer_dev_wealth_mscs_scope

Actual PII decryption execution remains unverified.

Do not retrieve secrets or attempt to bypass secret
permissions during this implementation.

For GENERATE with decryption enabled:

- Decrypt only the configured inflowSourceDescription
  column.
- Perform decryption before dependent contribution
  feature calculations.
- Validate the decrypted DataFrame.
- Preserve required columns, join keys and source grain.
- Ensure the existing contribution feature logic
  actually consumes the prepared DataFrame.
- Do not re-read the original encrypted column later.

For GENERATE with decryption disabled:

- Preserve normal flow for verified plaintext sources.
- Do not import or initialize the PII framework.
- Do not retrieve secrets.
- Reject known encrypted sources if plaintext values
  are required for feature calculations.

Do not classify encrypted ciphertext as a contribution
description.

For REUSE:

- Skip all PII decryption and PII validation.
- Do not require secret scope access.

Preserve existing aggregate decryption validation and
sanitized logging.

Never print or persist:

- Raw encrypted customer values.
- Raw decrypted customer values.
- Encryption keys.
- Actual secret values.
- Sensitive exception contents.

Do not create decrypted intermediate persistent tables.

Do not modify the normalized source table.


8. NORMALIZED SOURCE AND PII VALIDATION GATES
=============================================

Fix the incomplete normalized source validation gates
identified in the latest review.

The review identified:

- The normalized-column-verification flag is declared
  false but is not enforced.
- PII validation can report overall_status=PASS while
  mandatory business compatibility is NOT_VERIFIED.
- Normalized generation is currently blocked by the
  unverified web-source readiness configuration.

Implement the following:

A. Normalized source readiness

- Inspect all existing normalized readiness flags.
- Enforce normalized source column verification.
- Enforce required web-source mapping verification.
- Enforce required schema and source readiness checks.
- Enforce required historical coverage checks.
- Ensure no mandatory verification can be bypassed
  by changing only one readiness flag.

Keep all currently unverified readiness flags false.

Do not mark them true based only on local tests.

The approved normalized source schema contains:

mscs_mrt_account_engagement_web

Do not mark the normalized web mapping verified until
the actual schema, historical coverage and compatibility
with the existing web feature logic are validated.

B. PII validation

Distinguish:

- Structural validation.
- Technical decryption validation.
- Business compatibility validation.
- Overall feature readiness.

Do not report overall PASS when a mandatory validation
remains NOT_VERIFIED.

A non-null decrypted result alone does not prove that
decryption is correct.

Preserve actual framework-specific invalid ciphertext
and permission failure handling.

Ensure Spark lazy evaluation does not allow mandatory
decryption errors to remain undetected until after
feature persistence.

Read-only diagnostic validation may be supported where
safe, but must never bypass mandatory readiness checks
for persistence, publication or scoring.

C. Failure behaviour

Any mandatory source or PII validation failure must:

- Fail the appropriate generation or publication path.
- Prevent feature persistence when detected pre-write.
- Prevent successful snapshot publication.
- Prevent downstream scoring.
- Return a clear sanitized failure reason.


9. TRAINING AND SCORING FEATURE COMPATIBILITY
=============================================

Our current model was trained using features generated
from LANDING sources.

New operational scoring features will be generated using
NORMALIZED sources.

Preserve the same existing feature calculation logic
and model input contract across both source layers.

Do not change:

- Feature names and meanings.
- Feature transformations.
- Required model feature types.
- Model input ordering.
- Contribution classification rules.
- Existing NULL handling.
- Existing point-in-time feature calculations.
- Existing historical lookback periods.
- Existing base population eligibility.
- Existing temporal leakage protections.

Some features require up to 24 months of historical
source data. Preserve the actual lookback requirements
defined in the existing feature modules.

Do not reduce required historical coverage simply
because this is a scoring pipeline.

Do not use AccountSummary.reportingDate for historical
population filtering or ordering.

Preserve the existing approved as-of-date and account
eligibility logic.

Identify the runtime validation needed to compare
LANDING-generated and NORMALIZED-generated features for
a common scoring snapshot.

Include:

- Required source schema and column mapping comparison.
- Eligible account population comparison.
- Feature availability and data types.
- NULL and missing-value comparison.
- Feature value and distribution comparison.
- Existing contribution feature classification parity.
- Model input compatibility.
- Model prediction parity where appropriate.

Do not claim feature or model parity without actual
supporting runtime evidence.

Do not perform model retraining or tuning in this task.

Keep existing LANDING-based model development
functionality unchanged.


10. CANDIDATE SHAP CONFIGURATION
=================================

The latest review identified that the scoring notebook
unconditionally passes:

--candidate-shap-enabled

The existing standalone scoring notebook previously
used this argument and successfully completed DEV
provisional FULL_DRY_RUN and FULL_WRITE.

Therefore, do not assume this is a newly introduced
Phase 1 regression.

Inspect the existing SHAP authorization controls,
evidence requirements, feature mapping and notebook
argument handling.

If unconditional enablement conflicts with current
authorization requirements, introduce an explicit
configuration flag:

candidate_shap_enabled

Use the existing strict Boolean parsing conventions.

Preserve the previously authorized DEV provisional
behaviour when explicitly enabled.

Enforce existing evidence and authorization gates.

Do not enable unapproved SHAP usage.

Do not silently disable SHAP where the selected output
contract requires it.

If required SHAP functionality is not authorized,
fail clearly rather than generating an invalid output.

Do not:

- Remove SHAP functionality.
- Change SHAP calculations.
- Change feature attribution logic.
- Change churn-driver mappings.
- Modify model artifacts.
- Change prediction thresholds.
- Modify churn risk bands.
- Weaken existing business or DEV output controls.

If the notebook default changes, document the exact
parameters required to reproduce the previously
successful DEV provisional scoring behaviour.


11. MANUAL AND AUTOMATIC EXECUTION MODES
========================================

Preserve all four execution combinations:

MANUAL + REUSE

MANUAL + GENERATE

AUTO + REUSE

AUTO + GENERATE

MANUAL + REUSE:

- Existing pinned feature snapshot.
- Correct original source-layer context.
- No feature generation.
- No PII decryption.
- No feature writes.
- No secret scope dependency.

MANUAL + GENERATE:

- Explicit scoring date.
- Approved NORMALIZED feature sources.
- Required source readiness checks.
- Conditional PII decryption.
- Complete feature validation.
- Authorized persistence only.

AUTO + REUSE:

- Resolve the intended scoring month.
- Use the existing validated published snapshot.
- Use the exact registered feature Delta version.
- Preserve original source-layer provenance.
- Skip PII decryption.
- No feature writes.

AUTO + GENERATE:

- Resolve the previous completed calendar month using
  the configured Australia/Sydney business timezone.
- Check source readiness and required historical
  coverage.
- Generate features from NORMALIZED sources.
- Perform required PII decryption and validation.
- Validate the consolidated feature snapshot.
- Persist only when explicitly authorized.
- Validate the exact committed Delta version.
- Publish the validated scoring snapshot metadata.
- Allow downstream scoring only after successful
  publication.

Do not silently select arbitrary latest snapshots or
unvalidated Delta versions.

Preview mode must not publish an uncommitted snapshot
as ready for scoring.


12. DATABRICKS JOB INTEGRATION
==============================

Preserve the existing UI-managed Databricks job:

job_mscs_mrt_batch_scoring_3month_dev

The intended workflow contains two tasks.

TASK 1:

Task key:

mrt_feature_preparation

Notebook:

06_ml_mscs_mrt_feature_batch_job.ipynb

Responsibilities:

- Resolve feature and snapshot modes.
- Select the correct source layer.
- Reuse or generate a feature snapshot.
- Perform conditional PII decryption.
- Validate source and feature data.
- Perform authorized feature persistence.
- Verify the committed feature Delta version.
- Publish validated snapshot metadata.

TASK 2:

Task key:

mrt_batch_scoring

Notebook:

06_ml_mscs_mrt_batch_scoring_job.ipynb

Responsibilities:

- Consume the validated upstream snapshot handoff.
- Read the exact pinned feature Delta version.
- Load the existing approved or authorized candidate
  model according to existing controls.
- Generate predictions and applicable explanations.
- Validate scoring output.
- Persist only to an authorized output destination.

TASK 2 must depend on successful completion of TASK 1.

Preserve the existing:

feature_task_handoff_enabled

parameter and validated task-value integration.

Verify the producer and consumer contract for:

- snapshot_status
- scoring_date
- feature_delta_version
- feature_table
- eligible_account_count
- monthkey
- run_id

Preserve the existing task-value contract unless a
specific correction is necessary.

If source provenance must be propagated to scoring,
use a compatible validated metadata or task-value
extension and document the change.

Do not allow a missing, failed, stale or incomplete
handoff to fall back silently to notebook defaults
when handoff is enabled.

Keep the existing standalone scoring path functional
when handoff is disabled.

We will configure the task dependency manually in the
existing Databricks job UI.

The repository currently does not contain the actual
UI-managed scoring job definition.

Therefore:

- Do not create a competing Databricks job.
- Do not modify the unrelated sample Asset Bundle job.
- Do not create a duplicate scoring notebook.
- Do not add a separate PII decryption task.
- Do not add a separate PII validation task.
- Do not deploy or enable job scheduling.

Provide the exact manual Databricks UI configuration
required after implementation.


13. FILE STRUCTURE AND RESPONSIBILITIES
=======================================

Preserve the existing automated feature batch files:

01_ml_mscs_mrt_feature_batch_utils.py
02_ml_mscs_mrt_feature_batch_generation.py
03_ml_mscs_mrt_feature_batch_output.py
04_ml_mscs_mrt_feature_batch_validation.py
05_ml_mscs_mrt_feature_batch_execution.py
06_ml_mscs_mrt_feature_batch_job.ipynb

Preserve the existing batch scoring files:

01_ml_mscs_mrt_batch_security_utils.py
02_ml_mscs_mrt_batch_scoring.py
03_ml_mscs_mrt_batch_output.py
04_ml_mscs_mrt_batch_validation.py
05_ml_mscs_mrt_batch_execution.py
06_ml_mscs_mrt_batch_scoring_job.ipynb

Use the existing shared configuration:

ml_mscs_mrt_config.py

Reuse existing core feature engineering modules.

Keep source-specific configuration separate from
feature calculation logic.

Apply only targeted modifications needed to resolve
the identified review findings.

Follow the existing numbered load-sequence naming
convention.

Do not rename existing modules.

Do not perform Phase 2 file naming refactoring.

Do not introduce unnecessary helper files or
persistent tables.


14. REGRESSION TESTING
=======================

Add or extend focused tests covering the following.

A. Source layer tests

- Existing LANDING training defaults remain unchanged.
- Existing legacy feature modules remain compatible.
- NORMALIZED is used for automated scoring feature
  generation.
- REUSE correctly propagates the requested source
  context before population validation.
- Historical LANDING snapshot REUSE remains functional.
- Normalized snapshot REUSE retains its source context.
- Conflicting known source provenance is rejected.
- No silent fallback between source layers.

B. Persistence and publication tests

- Pre-write validation failure prevents persistence.
- Post-write validation failure prevents publication
  and successful downstream handoff.
- Ambiguous Delta commit identification fails safely.
- Failed registry publication prevents successful
  downstream handoff.
- Previously published valid snapshots are protected.
- Preview mode cannot publish an uncommitted snapshot.
- Snapshot replacement authorization remains enforced.

C. PII and normalized readiness tests

- PII decryption remains disabled by default.
- REUSE skips PII integration regardless of its flag.
- Known encrypted source with decryption disabled
  remains blocked when plaintext is required.
- Mocked permission-denied failure.
- Mocked decryption validation failure.
- Normalized source-column verification is enforced.
- Unverified web-source mapping remains blocked.
- Mandatory business compatibility NOT_VERIFIED
  prevents overall successful publication.
- No sensitive customer or secret values appear
  in validation logs.

D. SHAP and scoring tests

- Candidate SHAP Boolean configuration.
- Existing SHAP authorization and evidence controls.
- Previously authorized DEV provisional configuration
  remains reproducible.
- Existing standalone scoring notebook remains
  compatible.
- Missing or invalid upstream handoff is rejected.
- Existing output write authorization remains intact.

Run applicable existing and new local unit tests.

Run Python syntax checks.

Validate both notebook JSON and executable code cells.

Do not install additional local dependencies.

If Databricks, PySpark or other runtime dependencies
are unavailable, report those tests as pending.

Do not claim runtime verification based only on mocks
or syntax checks.


15. DEVELOPMENT AND SECURITY CONSTRAINTS
=========================================

Current limitations:

- Secret scope permission is unavailable.
- Actual normalized source schemas and coverage have
  not yet been fully verified.
- PII runtime correctness remains unverified.
- The current workspace does not have usable Git
  metadata.
- The new Phase 1 pipeline has not yet completed
  integrated Databricks runtime validation.

Do not:

- Initialize Git or reset existing changes.
- Claim baseline equivalence without evidence.
- Modify Sai's PII framework.
- Retrieve actual secrets.
- Bypass secret permissions.
- Execute live PII decryption.
- Change approved business feature definitions.
- Change existing model training behaviour.
- Change the trained model or model artifacts.
- Change the provisional output destination.
- Weaken output authorization or approval controls.
- Create, alter, truncate, overwrite or drop tables.
- Execute destructive rollback.
- Run live Databricks feature generation.
- Run live scoring or model training.
- Deploy to Databricks.
- Enable job schedules.
- Commit or push changes automatically.
- Perform Phase 2 renaming.

Preserve all existing user changes.

Keep modifications focused and minimal.


16. REQUIRED FINAL DELIVERABLE
===============================

After implementation, provide a concise report containing:

1. Exact modified files and the purpose of each change.

2. Resolution of the four previous FAIL findings:

   - Feature persistence and publication safety.
   - REUSE source-layer propagation.
   - Candidate SHAP configuration.
   - Normalized source and PII validation gates.

3. Final source-layer configuration and confirmation that:

   - Model development stays on LANDING.
   - Automated scoring feature generation uses NORMALIZED.
   - Existing historical snapshots retain their original
     source context.
   - Both pipelines reuse existing feature calculations.

4. Remaining runtime verification limitations.

5. Actual local test results and syntax check results.

6. Exact parameters for these execution scenarios:

   A. MANUAL + REUSE historical smoke test using:

      scoring_date=2025-10-31
      feature_delta_version=31
      Verified legacy source layer
      pii_decryption_enabled=false
      feature_write_enabled=false
      replace_existing_snapshot=false
      execution_mode=SMOKE_TEST
      write_enabled=false
      persistence_mode=DRY_RUN
      persistence_scope=DEV_PROVISIONAL

   B. MANUAL + REUSE historical FULL_DRY_RUN.

   C. MANUAL + GENERATE normalized features with:

      PII decryption enabled.
      Feature persistence disabled.
      No downstream scoring of an uncommitted snapshot.

   D. MANUAL + GENERATE with authorized feature
      persistence and downstream scoring.

   E. AUTO + GENERATE monthly automation with all
      required validations, permissions and approvals.

7. Exact candidate SHAP settings needed to reproduce
   the previously successful authorized DEV scoring
   behaviour.

8. Exact Databricks UI configuration steps for:

   - Adding mrt_feature_preparation.
   - Configuring its notebook and parameters.
   - Setting the existing mrt_batch_scoring dependency.
   - Configuring validated task-value handoff.
   - Enabling feature_task_handoff_enabled.
   - Keeping max concurrent runs at one.
   - Keeping scheduling disabled during validation.

9. Remaining normalized source schema, column and
   historical coverage verification requirements.

10. Required LANDING versus NORMALIZED feature and
    model compatibility validation.

11. Remaining PII secret permission and live
    decryption verification requirements.

12. Any required registry schema changes for separate
    review, without executing DDL.

13. Remaining persistence failure scenarios and
    controlled recovery instructions.

14. Final PASS / FAIL / NOT VERIFIED status for
    the corrected review findings.

Keep the report concise and evidence-based.

Implement the targeted corrections now.

Do not stop after producing an implementation plan.
