Implement a targeted update to the existing Member Retention
Analytics (MRT) automated feature preparation and batch
scoring pipeline to support an explicit temporary DEV web
engagement source exception.

Follow .github/copilot-instructions.md and existing project
coding, configuration and architectural conventions.

Inspect the current implementation before modifying files.

Do not redesign the pipeline or duplicate existing feature
engineering logic.

============================================================
1. CONFIRMED IMPLEMENTATION AND RUNTIME BASELINE
============================================================

The existing Databricks job:

job_mscs_mrt_batch_scoring_3month_dev

contains:

Task 1: mrt_feature_preparation
Task 2: mrt_batch_scoring

Task 2 depends on successful completion of Task 1.

The integrated Databricks workflow has successfully completed:

- Historical feature snapshot validation
- Native Databricks task-value handoff
- Integrated SMOKE_TEST
- Integrated FULL_DRY_RUN

Confirmed historical regression baseline:

- scoring_date: 2025-10-31
- feature_mode: REUSE
- snapshot_mode: MANUAL
- feature_delta_version: 31
- source_layer: LANDING
- eligible_account_count: 842259
- candidate_feature_count: 92
- model_input_feature_count: 82
- transformed_model_slot_count: 546
- model: existing XGBoost 3-month candidate
- classification_threshold: 0.64
- scored_accounts: 842259
- predicted_churners: 68346
- predicted_non_churners: 773913
- predicted_churn_rate: approximately 8.11%
- invalid_scores: 0
- missing_scoring_keys: 0
- extra_scoring_keys: 0

Aggregate prediction results matched the previous standalone
full-population scoring run.

This is aggregate regression evidence, not yet proof of
account-level prediction parity.

The previous Databricks task-value issue was resolved by:

- Supporting None and True return values from taskValues.set()
- Rejecting False and unexpected return values
- Preserving downstream dynamic-reference validation
- Preserving fail-closed scoring behavior

Do not modify the validated task-value handoff mechanism.

The existing batch scoring workflow must remain unchanged
unless a directly related compatibility defect is identified.

============================================================
2. EXISTING VALIDATION NOTEBOOK
============================================================

The dedicated read-only DEV validation notebook is:

ml_mscs_mrt_normalized_source_validation.ipynb

It uses the existing validation-only helper module and
centralized source mappings.

The previous local test result was:

- 50 tests passed
- 13 NORMALIZED validation tests
- 37 existing workflow regression tests
- Python syntax validation passed
- Seven notebook cells passed syntax validation
- Notebook JSON validation passed

Live Databricks execution completed:

Cell 1:
Configuration and initialization.

Cell 2:
Source dependency inventory.

Cell 3:
Schema and required-column validation.

Cell 4:
Historical coverage and diagnostic data parity.

Current diagnostic configuration:

{
    "as_of_date": "2025-10-31",
    "validation_mode": "DIAGNOSTIC",
    "diagnostic_row_limit": "10000",
    "run_expensive_checks": "false",
    "pii_validation_enabled": "false",
    "contribution_validation_enabled": "false",
    "expected_run_as_identity": "",
    "pii_match_columns": "[]",
    "pii_match_key_approval_reference": ""
}

Diagnostic row prefixes are bounded checks, not representative
samples or full-population evidence.

Do not treat diagnostic row-count differences as confirmed
full-population source mismatches.

============================================================
3. CONFIRMED NORMALIZED WEB ENGAGEMENT SOURCE ISSUE
============================================================

The official NORMALIZED source table:

mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_engagement_web

exists and is accessible.

Required columns are available.

However, an independent full-table SQL query executed in
Databricks confirmed:

- total_records: 0
- distinct_accounts: 0
- earliest_request_date: NULL
- latest_request_date: NULL
- records_until_snapshot: 0
- records_in_12_month_window: 0
- records_in_2026: 0

This is a confirmed empty source table, not a diagnostic
sampling issue.

The official NORMALIZED web engagement source cannot currently
supply the required web engagement feature inputs.

Do not create synthetic source data, populate this table,
or alter its schema.

Treat official NORMALIZED web source availability and
completion as an outstanding data engineering dependency.

============================================================
4. EXISTING TEMPORARY WEB ENGAGEMENT SOURCE
============================================================

The existing temporary development table is:

mer_wealth_dev.mer_wealth_landing_edge.accountengagementweb_ML_test

This table was already used during historical feature
engineering and model training.

An independent full-table SQL validation confirmed:

- total_records: 100000
- distinct_accounts: 100000
- earliest_request_date: 2021-11-15
- latest_request_date: 2026-11-17
- records between 2024-11-01 and 2025-10-31: 30404
- records during calendar year 2026: 775

The temporary source contains data suitable for controlled
historical DEV testing, subject to coverage validation.

Important limitations:

- It is an incomplete development extract.
- It has limited recent coverage.
- Its latest observed request date is 2026-11-17.
- It contains exactly one observed record per distinct account.
- It may not represent complete interaction histories.
- It must not be treated as a production-ready source.
- It must not be represented as equivalent to the future
  fully populated NORMALIZED web engagement source.

Do not hardcode these observed record counts or dates as
permanent validation thresholds.

Compute actual coverage and quality metrics at runtime.

============================================================
5. CONFIRMED DATA TYPE DIFFERENCES
============================================================

The existing schema validation identified the following
web engagement source differences:

Column                 LANDING       NORMALIZED
------------------------------------------------
accountID              STRING        INT
requestId              STRING        INT
requestDate            DATE          DATE
jobTypeDescription     STRING        STRING

The existing validation indicates that requestId is diagnostic
only, and the reviewed feature builder retains duplicate
events according to its existing business logic.

Requirements:

- Inspect existing account identifier standardization.
- Preserve current account matching behavior.
- Do not blindly cast identifiers.
- Check for non-numeric identifiers, leading zeros, overflow,
  nulls and possible conversion collisions where relevant.
- Validate identifier conversions before approving the future
  official NORMALIZED web source.
- Preserve the existing duplicate-event treatment.
- Do not introduce new event deduplication rules.
- Do not introduce new web engagement business definitions.

The official NORMALIZED web data type differences do not
need to be resolved through speculative transformations
against an empty table.

Keep unresolved future-source compatibility checks visible.

Additional NORMALIZED audit columns such as:

- audit_load_timestamp
- audit_run_id

must remain excluded from business event-date selection and
model features unless already explicitly required by the
existing approved contract.

============================================================
6. FINAL SOURCE STRATEGY
============================================================

Preserve the following architecture:

Historical feature engineering:
    LANDING

Historical training:
    LANDING

Historical retraining:
    LANDING

Ground truth generation:
    LANDING

Historical model development and validation:
    LANDING

Monthly operational feature generation:
    NORMALIZED

Monthly batch scoring:
    Validated persisted feature snapshot

Temporary DEV exception:
    Web engagement may use accountengagementweb_ML_test
    until the official NORMALIZED source is populated,
    validated and approved.

Source schemas:

LANDING:
mer_wealth_dev.mer_wealth_landing_edge

NORMALIZED:
mer_wealth_dev.mer_wealth_normalized

Existing feature destination:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Existing DEV provisional scoring output:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

Do not globally replace LANDING with NORMALIZED.

Do not globally override NORMALIZED with LANDING when the
temporary web exception is enabled.

All other feature sources must continue using their configured
NORMALIZED mappings during NORMALIZED feature generation.

============================================================
7. REQUIRED CENTRALIZED SOURCE CONFIGURATION
============================================================

Inspect the existing centralized source resolver,
configuration and source readiness controls.

Extend the existing implementation to support an explicit
DEV-only temporary web engagement source exception.

Requirements:

1. Preserve the existing LANDING source mappings.

2. Preserve the existing official NORMALIZED web mapping:

   mer_wealth_dev.mer_wealth_normalized
       .mscs_mrt_account_engagement_web

3. Support an explicitly enabled temporary DEV web mapping:

   mer_wealth_dev.mer_wealth_landing_edge
       .accountengagementweb_ML_test

4. Keep the temporary exception disabled by default.

5. Restrict the exception to explicitly authorized
   development execution.

6. Use an allowlisted source configuration.

7. Do not accept arbitrary table names through free-form
   parameters for the temporary exception.

8. Reject use of the temporary exception in UAT or PROD.

9. When the exception is disabled, use the official
   NORMALIZED web source.

10. Do not introduce automatic fallback based on:
    - Empty tables
    - Missing tables
    - Permission errors
    - Schema validation errors
    - Runtime exceptions

11. Do not silently substitute LANDING sources when a
    NORMALIZED validation fails.

12. Make switching to the future official NORMALIZED web
    source possible through configuration changes only,
    after its validation and approval.

13. Follow the existing project parameter conventions.
    Reuse existing controls where suitable rather than
    creating unnecessary duplicate feature flags.

14. Document the exact configuration parameter names,
    supported values, defaults and authorization rules.

Do not enable the temporary exception automatically in the
existing successful batch scoring job.

============================================================
8. UPDATE NORMALIZED SOURCE VALIDATION NOTEBOOK
============================================================

Update:

ml_mscs_mrt_normalized_source_validation.ipynb

and its existing validation-only helper.

Retain the notebook's seven-cell structure.

The validation report must clearly distinguish:

A. Official NORMALIZED web source:

- Table accessibility
- Required columns
- Record count
- Identifier compatibility
- Date coverage
- Source readiness

B. Temporary development web source:

- Table accessibility
- Required columns
- Actual record count
- Distinct account count
- Date coverage
- Data freshness
- Account identifier compatibility
- Feature-relevant event coverage
- Record grain and duplicate-event observations
- Known extract limitations

C. Effective configured source:

- Requested source layer
- Actual effective web source
- Temporary exception enabled or disabled
- Actual source table used
- DEV-only restriction
- Applicable approval status
- Runtime coverage limitations

Report official NORMALIZED availability independently even
when the temporary exception is enabled.

The official NORMALIZED web readiness result must remain
failed, not ready or not verified while the source is empty.

Do not falsely mark the official web source as validated
simply because the temporary source is available.

The temporary source may be approved separately for
controlled DEV testing only.

============================================================
9. NORMALIZED SOURCE AND POPULATION VALIDATION
============================================================

Continue validating all other required NORMALIZED sources
using the existing dependency inventory.

Preserve checks for:

- Table existence
- Read access
- Required input columns
- Data types
- Nullability
- Account identifiers
- Record grain
- Duplicate keys where applicable
- Reference-table mappings
- Historical coverage
- Date distributions
- Monetary amount aggregates
- Business value compatibility

Retain the configurable diagnostic and full validation modes.

For full-population comparisons, use equivalent business
date windows and record grain.

Do not compare independently limited row prefixes and claim
full-population parity.

Validate the base population using existing eligibility rules:

- fundJoinDate <= as_of_date
- Existing exitDateRecorded logic
- Existing deceased-account exclusion logic
- Existing eligibility rules
- Existing business date controls

Do not use AccountSummary.reportingDate for historical
filtering or ordering.

Validate the lookback periods required by existing features,
including the 12-month and 24-month windows where applicable.

Derive exact lookback periods from the existing feature code.

Do not assume that all NORMALIZED sources have equivalent
historical coverage.

Classify actual differences separately as:

- Mapping or schema issue
- Source retention difference
- Refresh timing difference
- Legitimate grain transformation
- Incomplete source coverage
- Historical point-in-time limitation
- Unresolved business compatibility issue

Do not change existing feature definitions to force
LANDING and NORMALIZED row counts to match.

============================================================
10. PII DECRYPTION AND CONTRIBUTION VALIDATION
============================================================

The platform team resolved the earlier PII decryption
permission issue.

The existing independent Databricks PII test executed
successfully against:

mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow

Target encrypted column:

inflowSourceDescription

Previous observed aggregate metrics before and after
decryption:

- total_records: 18417692
- non_null_records: 17455517
- null_records: 962175
- empty_records: 0

These aggregate counts matched before and after decryption.

However, matching counts alone do not prove cryptographic
correctness, row-level preservation or business compatibility.

Preserve the existing validation notebook checks for:

- Existing decryption wrapper compatibility
- Approved execution identity and secret access
- Successful decryption execution
- Row-count preservation
- Record-grain preservation
- Row-level null preservation
- Unexpected nulls
- Empty decrypted values
- Measurable decryption failures
- Schema preservation
- Unchanged non-target columns
- Known-value or synthetic round-trip evidence where supported
- Approved LANDING versus decrypted NORMALIZED comparisons
- Existing contribution classification compatibility
- Existing derived contribution feature compatibility

Reliable row-level comparisons require approved, unique,
non-null matching record keys.

Do not invent matching keys or approval references.

Reuse Sai's existing PII framework unchanged.

Do not modify encryption algorithms, cryptographic settings,
secret handling or the underlying PII framework.

PII decryption applies to the designated NORMALIZED money
inflow field only, following existing approved configuration.

The temporary web source exception must not disable or bypass
PII validation requirements.

Never expose:

- Raw encrypted values
- Raw decrypted values
- Encryption keys
- Secret values
- Member identifiers
- Account-level sensitive records

Use aggregate-only validation output.

Do not persist raw decrypted PII.

Do not create tables containing decrypted PII.

Do not enable PII validation automatically in the notebook
defaults or existing production-oriented job configuration.

============================================================
11. FEATURE ENGINEERING COMPATIBILITY
============================================================

The consolidated feature engineering pipeline must continue
using the existing 92 candidate feature definitions.

When the explicit temporary DEV exception is selected:

- Resolve all other source dependencies through NORMALIZED.
- Resolve only web engagement through the approved temporary
  LANDING source.
- Execute the same existing web engagement feature module.
- Preserve business event classifications.
- Preserve 90-day and 12-month feature windows where already
  defined in the existing code.
- Preserve duplicate handling.
- Preserve account-level feature grain.
- Preserve null and default-value treatment.
- Preserve existing final feature schema.
- Preserve the model's expected inputs and transformation
  contract.

Do not duplicate the web engagement feature module.

Do not create a separate feature engineering pipeline for
the temporary source.

Do not remove web engagement features from the model input
because the official NORMALIZED table is empty.

Do not silently replace missing web history with synthetic
values or treat missing source coverage as confirmed
absence of member activity.

============================================================
12. READINESS GATES AND SOURCE PROVENANCE
============================================================

Inspect existing readiness controls for:

- NORMALIZED source mappings
- Required column verification
- Official NORMALIZED web engagement readiness
- PII business compatibility
- Feature generation
- Snapshot publication
- Scoring eligibility
- Output persistence

Preserve fail-closed behavior.

An explicitly authorized temporary DEV web exception may
satisfy the web-source requirement for a controlled DEV
generation preview, provided its applicable checks pass.

It must not:

- Mark the official NORMALIZED web source ready.
- Automatically enable any global readiness flag.
- Bypass other mapping and schema checks.
- Bypass PII decryption correctness checks.
- Bypass contribution classification validation.
- Bypass snapshot validation or scoring eligibility.
- Bypass write authorization.
- Authorize UAT or PROD execution.

Preserve source provenance.

The runtime evidence must distinguish:

- Requested operational source layer: NORMALIZED
- Effective web source: existing temporary LANDING extract
- Temporary web exception: enabled or disabled
- Source coverage limitations
- Validation scope
- Applicable readiness status

Do not label a snapshot using the temporary web source as
fully NORMALIZED without recording the exception.

Integrate this provenance with existing approved metadata
contracts where supported.

If additional registry schema changes are necessary, report
them separately.

Do not create or migrate the registry in this task.

Do not invent registry table names.

Do not modify the approved feature table schema simply to
introduce source provenance fields.

============================================================
13. PRESERVE EXISTING BATCH WORKFLOW
============================================================

Do not disturb:

06_ml_mscs_mrt_feature_batch_job.ipynb

06_ml_mscs_mrt_batch_scoring_job.ipynb

except for minimal producer-side configuration propagation
if directly needed to support the explicit source exception.

Preserve both existing task keys:

mrt_feature_preparation

mrt_batch_scoring

Preserve all eight existing handoff metadata keys:

- snapshot_status
- scoring_date
- feature_delta_version
- feature_table
- feature_source_layer
- eligible_account_count
- monthkey
- run_id

Do not change their meaning or existing validation.

Do not modify downstream dynamic-reference parameter logic.

Preserve:

- REUSE behavior
- GENERATE readiness requirements
- MANUAL snapshot selection
- AUTO snapshot selection controls
- Standalone notebook compatibility
- SMOKE_TEST
- FULL_DRY_RUN
- FULL_WRITE authorization controls
- Preview-only scoring exclusion
- Candidate SHAP enablement controls
- Destination allowlisting
- Existing feature persistence safeguards
- Existing prediction output safeguards

Do not modify the existing successful job task JSON
configuration automatically.

Do not enable GENERATE, AUTO or FULL_WRITE.

Do not enable feature or prediction writes.

============================================================
14. REGRESSION TESTING REQUIREMENTS
============================================================

Add or update targeted local regression tests to verify:

1. Existing LANDING source resolution is unchanged.

2. Default NORMALIZED resolution uses the official
   NORMALIZED web source.

3. An explicitly enabled and authorized DEV exception
   resolves web engagement to:

   mer_wealth_dev.mer_wealth_landing_edge
       .accountengagementweb_ML_test

4. All other feature sources remain NORMALIZED when the
   temporary web exception is enabled.

5. Unauthorized temporary exception usage is rejected.

6. UAT and PROD reject the temporary exception.

7. Arbitrary or non-allowlisted web source overrides are
   rejected.

8. Empty, missing or inaccessible official web sources do
   not trigger silent fallback.

9. Missing or inaccessible temporary sources fail the
   applicable DEV readiness check.

10. Diagnostic coverage cannot establish full-source
    readiness.

11. Temporary source historical coverage and freshness
    limitations are represented in validation evidence.

12. Official NORMALIZED web readiness remains unverified or
    not ready when the official source is empty.

13. Temporary DEV readiness is separate from official
    NORMALIZED production readiness.

14. Source provenance clearly identifies the effective
    web source and temporary exception.

15. PII decryption and business compatibility gates remain
    enforced.

16. REUSE behavior does not change.

17. Existing task-value handoff continues to work.

18. Preview-only feature snapshots cannot publish scoring
    eligibility.

19. Existing feature schema and model input contracts
    remain unchanged.

20. Feature and prediction write authorization controls
    remain unchanged.

Run all relevant existing regression tests, including the
previously passing 50 tests.

Add new targeted tests where required.

Perform Python syntax validation.

Perform notebook JSON and code-cell syntax validation.

Report actual test results, including any failures or
checks that cannot be performed locally.

Do not claim live Databricks runtime verification based on
local test results alone.

============================================================
15. STRICT SCOPE AND SAFETY RESTRICTIONS
============================================================

Do not modify:

- Existing churn target definition
- Historical training logic
- Historical retraining logic
- Existing feature definitions
- Feature count
- Model selection
- Model artifacts
- Model thresholds
- Model input schema
- Data leakage controls
- Sai's PII framework
- Existing scoring algorithm
- Candidate SHAP computation
- Output business semantics
- Approved feature table destination
- Approved DEV provisional prediction output destination
- Existing business date eligibility logic

Do not rename files at this stage.

The remaining file renaming to Sai's naming convention
will be performed as a separate final code-cleanup activity,
after functional NORMALIZED integration is validated.

A full post-renaming regression cycle will be performed
separately.

Do not install packages.

Do not run Databricks jobs.

Do not deploy files.

Do not access live secrets from Copilot.

Do not create, modify, truncate or delete database tables.

Do not write or replace any feature snapshots.

Do not write prediction records.

Do not enable automatic job scheduling.

Do not fabricate business approvals or runtime evidence.

Keep unrelated code changes to an absolute minimum.

============================================================
16. EXPECTED FINAL REPORT
============================================================

At the end, provide a concise but complete report containing:

1. Exact files created or modified.

2. Existing centralized source resolver changes.

3. Before and after source resolution behavior:
   - Historical LANDING mode
   - Default NORMALIZED mode
   - Explicit temporary DEV web exception mode

4. Exact configuration parameter names, values and defaults.

5. Exact instructions to enable the temporary web exception
   for the DEV validation notebook.

6. Complete copy-paste JSON of the recommended next
   diagnostic validation parameters.

7. Complete copy-paste JSON of the recommended next full
   validation parameters, keeping unapproved PII checks
   and approval-dependent comparisons disabled.

8. Instructions for enabling approved PII and contribution
   checks separately.

9. Instructions to switch back to the official NORMALIZED
   web source after population and approval.

10. Updated notebook cell-by-cell execution instructions.

11. Regression test results.

12. Confirmation that production-oriented readiness gates
    remain disabled and fail-closed.

13. Confirmation that the existing successful integrated
    scoring workflow remains unchanged.

14. Exact files requiring synchronization to Databricks.

15. Outstanding runtime validation prerequisites.

16. Any required source-owner or business approvals.

Do not claim the NORMALIZED feature generation workflow
has passed until actual Databricks runtime validation
has been completed.

Implement only the targeted DEV temporary web engagement
source exception and its associated validation and
regression coverage now.
