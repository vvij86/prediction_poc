Continue from the existing Phase 1 automated feature
engineering implementation in the member_retention project.

Read and follow the existing .github/copilot-instructions.md
and notebook-specific Copilot instructions.

Inspect the existing implementation before making changes.
Do not recreate the automated feature engineering pipeline.

OBJECTIVE
=========

Enhance the existing automated feature generation pipeline
to support configurable PII decryption and automatic
decryption validation using Sai's supplied pii_framework.

Continue to support both manual historical snapshot testing
and automated monthly feature generation.

Keep this implementation within Phase 1.

Do not perform Phase 2 file renaming, unrelated refactoring,
model training, model tuning or feature definition changes.


1. EXISTING WORKING BASELINE
============================

The existing batch scoring pipeline has successfully completed
both FULL_DRY_RUN and FULL_WRITE in Databricks DEV.

Validated historical scoring snapshot:

- Scoring date: 2025-10-31
- Feature Delta version: 31
- Monthkey: 202510
- Total output records: 842259
- Unique accounts: 842259
- Duplicate records: 0

Existing provisional scoring output table:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

Existing persistent feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Do not introduce regressions into the existing working
batch scoring implementation.

The Phase 1 feature automation changes are available locally
but have not yet been formally reviewed and deployed for
runtime validation.


2. EXISTING FILE STRUCTURE
==========================

The existing automated feature generation files are:

01_ml_mscs_mrt_feature_batch_utils.py
02_ml_mscs_mrt_feature_batch_generation.py
03_ml_mscs_mrt_feature_batch_output.py
04_ml_mscs_mrt_feature_batch_validation.py
05_ml_mscs_mrt_feature_batch_execution.py
06_ml_mscs_mrt_feature_batch_job.ipynb

The existing batch scoring files are:

01_ml_mscs_mrt_batch_security_utils.py
02_ml_mscs_mrt_batch_scoring.py
03_ml_mscs_mrt_batch_output.py
04_ml_mscs_mrt_batch_validation.py
05_ml_mscs_mrt_batch_execution.py
06_ml_mscs_mrt_batch_scoring_job.ipynb

Existing reusable modules include:

ml_mscs_mrt_config.py
ml_mscs_mrt_contribution_features.py
ml_mscs_mrt_consolidated_features.py

And other existing reusable feature engineering modules.

Reuse these files wherever possible.

Do not create a duplicate feature generation pipeline.
Do not rename any existing files.
Do not create unnecessary helper modules.


3. NORMALIZED SOURCE TABLE CONFIGURATION
========================================

Automated feature generation must use approved normalized
source tables from:

Catalog: mer_wealth_dev
Schema: mer_wealth_normalized

The specific source requiring PII decryption is:

mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow

Column requiring decryption:

inflowSourceDescription

Centralize static source table mappings in the existing
ml_mscs_mrt_config.py.

Avoid hardcoding source table names separately across
individual feature modules or notebook cells.

The notebook should contain runtime parameters and
orchestration, not duplicated source table mappings.

Preserve existing historical and legacy source configurations.

Do not globally replace existing landing source mappings
used by historical development and model training.

Inspect the current source-layer configuration and extend
it consistently to support NORMALIZED if required.

For automated feature generation, use NORMALIZED sources.

Do not infer normalized column mappings solely from table
names. Identify mappings that require actual Databricks
schema validation and report them.

The normalized schema contains the MRT source tables,
including mscs_mrt_account_engagement_web.

The previous Phase 1 implementation identified an
unconfirmed temporary web source mapping.

Review the normalized web source mapping but do not remove
the existing generation safety gate until its schema,
coverage and compatibility have been verified.

Do not silently fall back to temporary or landing tables
when NORMALIZED is selected.


4. SAI'S PII FRAMEWORK
======================

The supplied PII framework is already available under:

notebook/pii_framework/

Files:

__init__.py
pii_decryption.py
pii_encryption.py
pii_get_encryption_key.py

Read these files to understand their actual implementation,
function signatures, Spark context requirements, secret
retrieval behaviour and error handling.

Reuse Sai's framework exactly as intended.

Do not modify, rename or duplicate the supplied framework.

Do not implement custom encryption, AES decryption,
key derivation or secret retrieval logic.

The following import has already succeeded in Databricks:

from pii_framework import decrypt_table

The existing manual test used these arguments:

decrypt_table(
    source_table_name=(
        "mer_wealth_dev.mer_wealth_normalized."
        "mscs_mrt_account_money_inflow"
    ),
    columns_to_decrypt=["inflowSourceDescription"],
    secret_scope="mer_dev_wealth_mscs_scope",
    secret_key_name="key_mongo_sql_pass",
    key_encoding="passphrase-sha256",
    input_format="base64"
)

The manual test also initialized Spark and dbutils
in the following framework modules:

pii_framework.pii_decryption
pii_framework.pii_get_encryption_key

Inspect the supplied framework and determine the correct,
minimal runtime initialization approach.

The manual notebook test selected only the encrypted column
for testing purposes.

Do not repeat that restricted selection in the production
feature engineering path if it removes other required
columns.

Preserve account identifiers, transaction dates, amounts,
join keys and every column required by existing
contribution feature calculations.

Use the actual framework API contract rather than assuming
the example above is its complete signature.


5. CONFIGURABLE PII DECRYPTION FLAG
==================================

Introduce the following configuration parameter:

pii_decryption_enabled = False

Store the default value centrally in:

ml_mscs_mrt_config.py

Expose it as a configurable Databricks notebook widget or
job parameter in:

06_ml_mscs_mrt_feature_batch_job.ipynb

Suggested notebook parameter:

"pii_decryption_enabled": "false"

Support true and false through the existing strict Boolean
parameter parsing pattern.

Reject invalid Boolean values.

Do not use bool("false") or similar unsafe string-to-Boolean
conversion.

Propagate the resolved Boolean configuration consistently
through the feature execution and generation layers.

Do not hardcode the flag inside contribution feature logic.

The parameter must be configurable from the feature
preparation task without modifying Python code.

Keep the configuration of the following static values in
the shared config, following existing environment-specific
configuration conventions:

- PII source table
- Encrypted column name
- Secret scope reference
- Secret key name reference
- Key encoding
- Input format

Only store secret references.

Never store actual secret values, encryption passwords or
derived encryption keys in source code, notebook widgets,
configuration files or logs.


6. DECRYPTION EXECUTION BEHAVIOUR
================================

CASE A: feature_mode=GENERATE
        pii_decryption_enabled=true

- Load the approved normalized source.
- Invoke Sai's framework to decrypt only
  inflowSourceDescription.
- Validate the decrypted result.
- Pass the validated DataFrame into the existing
  contribution feature engineering logic.
- Continue normal consolidated feature generation.

Perform decryption before any classification, filtering,
mapping or aggregation that depends on the plaintext
inflowSourceDescription values.

Inspect all usages of inflowSourceDescription in the
existing feature modules.

Ensure the contribution feature logic actually consumes
the decrypted DataFrame instead of re-reading the original
encrypted table later.

Preserve the source record grain and row identity.

Do not join decrypted results back using row position,
non-unique account identifiers or unverified join keys.

Prefer processing the complete required DataFrame through
the framework if supported.

Avoid repeated decryption of the same source within a
single feature generation run.

Use existing safe date filters before decryption if
supported by the framework without changing the required
historical feature population.


CASE B: feature_mode=GENERATE
        pii_decryption_enabled=false

- Do not invoke the decryption framework.
- Do not retrieve any secret.
- Preserve the normal feature engineering flow for sources
  verified to contain plaintext values.

IMPORTANT:

The normalized account money inflow table currently contains
encrypted inflowSourceDescription values.

Do not silently process encrypted ciphertext as normal
contribution descriptions.

If this known encrypted source is selected with decryption
disabled and the column is required by feature engineering,
fail early with a clear configuration error.

Do not replace encrypted values with NULL, zero, empty
strings or default classifications merely to allow the job
to complete.

Do not silently change contribution feature semantics.


CASE C: feature_mode=REUSE

- Skip raw-source PII decryption entirely.
- Do not import or initialize the PII framework.
- Do not retrieve secrets.
- Do not execute PII decryption validation.
- Reuse the existing validated and pinned feature snapshot.

This must work regardless of the PII decryption flag.

Historical feature snapshot testing must continue to work
without secret scope permission.


7. PII DECRYPTION VALIDATION
============================

Implement automatic decryption validation as an internal
quality gate within the existing feature preparation task.

Prefer implementing reusable validation logic in:

04_ml_mscs_mrt_feature_batch_validation.py

Use the existing feature batch validation conventions.

Do not create a separate Databricks job task for PII
decryption or its validation.

Validate the following:

A. Structural validation

- Required source columns are available.
- The encrypted target column exists.
- Required feature engineering columns are preserved.
- Source row count and decrypted row count reconcile.
- Record identity and original source grain are preserved.
- No records are unexpectedly lost or duplicated.
- Decrypted column has the expected plaintext data type.
- Other required source columns remain unchanged.

B. Decryption validation

- Original NULL values are handled according to the
  approved framework contract.
- Unexpected NULL values introduced by decryption are
  identified.
- Non-null ciphertext decryption failures are identified
  using the actual framework behaviour.
- Empty or invalid encrypted values are handled according
  to the approved framework contract and source rules.
- Any authentication, secret retrieval, incorrect key
  or invalid ciphertext failures are treated as failures.

Inspect how Sai's actual framework reports decryption
failures.

Do not assume that a non-null result alone proves successful
or correct decryption.

Do not invent decryption success metrics that cannot be
established using the actual framework.

C. Business compatibility validation

Validate compatibility of the decrypted column with the
existing contribution feature classification rules.

Where existing feature validation rules allow it, report
aggregate information about unmatched classification
values, unexpected categories or abnormal feature results.

Do not introduce new business classifications or arbitrary
thresholds.

Preserve all existing valid NULL and unknown-category
handling rules.

D. Spark execution validation

Account for lazy DataFrame execution.

Ensure any mandatory decryption validation is materialized
before feature persistence or snapshot publication.

Do not rely solely on successful creation of a DataFrame
as evidence that decryption succeeded.

Avoid unnecessary repeated full-table scans or expensive
validation actions.

Use efficient Spark aggregate calculations where possible.

Do not collect raw customer data to the driver.


8. VALIDATION SUMMARY AND JOB LOGGING
=====================================

Print a concise, structured aggregate validation summary
in the feature preparation job output.

Follow the existing project logging conventions.

Example output format:

----------------------------------------------------------
PII DECRYPTION VALIDATION
----------------------------------------------------------
Feature mode             : GENERATE
Source layer             : NORMALIZED
PII decryption enabled   : true
Source table             : mscs_mrt_account_money_inflow
Decrypted column         : inflowSourceDescription
Source record count      : <actual count>
Decrypted record count   : <actual count>
Original NULL count      : <actual count>
NULL preservation        : PASS / FAIL
Unexpected NULL count    : <actual count>
Decryption failure count : <actual count if measurable>
Row count validation     : PASS / FAIL
Schema validation        : PASS / FAIL
Record grain validation  : PASS / FAIL
Business compatibility   : PASS / FAIL / NOT_VERIFIED
Execution duration       : <actual seconds>
Overall status           : PASS / FAIL
----------------------------------------------------------

The above is an example format, not actual data.

Do not hardcode validation counts or success statuses.

Report unavailable metrics honestly and explain the
limitation.

For REUSE mode, report:

PII decryption status: SKIPPED - REUSE mode

For an approved plaintext source with decryption disabled,
report:

PII decryption status: SKIPPED - Decryption disabled

Never print or display actual encrypted or decrypted
customer values.

Do not use display(), show(), collect(), take(), toPandas()
or similar operations to expose raw decrypted values.

Do not expose account-level sample data in automated
notebook outputs.

Only collect aggregate validation metrics where necessary.

Never log secret values, derived keys, passwords or sensitive
exception contents.


9. FAILURE HANDLING AND SECRET PERMISSIONS
==========================================

The current developer does not have permission to perform
secret-scopes/get on the following scope:

mer_dev_wealth_mscs_scope

The existing manual decryption notebook fails with
PERMISSION_DENIED when retrieving the secret.

Actual encryption and decryption execution has therefore
not yet been validated in Databricks.

Implement the integration without requiring live secret
access during local development.

When decryption is enabled and secret access is unavailable:

- Fail with a clear, sanitized permission-related error.
- Do not bypass or attempt to circumvent the permission.
- Do not use alternative credentials.
- Do not request or embed the actual secret value.
- Do not fall back to processing encrypted descriptions.
- Do not write a feature snapshot.
- Do not publish successful snapshot metadata.
- Do not permit downstream batch scoring.

If any mandatory decryption or feature validation fails,
terminate the feature preparation task.

Do not catch and suppress validation exceptions just to
return successful notebook execution.

The actual Databricks job Run As identity must have the
required permissions before automated decryption can be
enabled and tested.


10. FEATURE ENGINEERING AND PERSISTENCE
=======================================

Continue to reuse the existing consolidated feature
engineering pipeline.

Preserve:

- Existing base population rules.
- Account-level feature grain.
- Existing contribution feature calculations.
- Existing feature definitions and transformations.
- Existing required historical lookback periods.
- Existing point-in-time and temporal leakage protections.
- Existing feature schema expected by the trained model.
- Existing NULL handling.
- Existing feature snapshot validation.

Do not use AccountSummary.reportingDate for historical
population filtering or ordering.

Preserve the existing approved historical eligibility rules.

Continue using the existing persistent feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Do not create a new permanent feature table.

Do not create a decrypted intermediate persistent table.

Do not modify, overwrite or update the normalized source
table.

Decryption must be a read-side transformation used only
during feature engineering.

Do not persist raw decrypted inflowSourceDescription in
the final feature table, staging tables, checkpoints or
other durable storage.

Persist only the approved existing derived feature columns.

Inspect existing persistence, caching and checkpointing paths
to ensure raw decrypted values are not unintentionally
materialized in durable intermediate storage.

Preserve monthly historical snapshots.

Preserve existing snapshot-scoped persistence and
replacement authorization controls.

Never perform a full feature table overwrite.

Preserve feature_write_enabled and
replace_existing_snapshot safety flags.

Preserve existing Delta version pinning, validation,
snapshot registry and task-value publication behaviour.

Do not create or alter registry tables in this task.


11. MANUAL AND AUTOMATIC MODE SUPPORT
=====================================

Preserve all four existing feature execution combinations:

MANUAL + REUSE
MANUAL + GENERATE
AUTO   + REUSE
AUTO   + GENERATE

MANUAL + REUSE:

- Read an existing feature snapshot using the explicit
  scoring_date and feature_delta_version.
- Skip PII decryption.
- Do not require secret permissions.
- Do not perform feature persistence.

MANUAL + GENERATE:

- Generate features for an explicitly specified scoring date.
- Use the approved configured source layer.
- Apply PII decryption when enabled and required.
- Validate the feature data.
- Persist only when explicitly authorized.

AUTO + REUSE:

- Resolve the intended snapshot month using the existing
  automatic date resolution.
- Reuse the validated published snapshot and exact
  registered Delta version.
- Skip PII decryption.

AUTO + GENERATE:

- Resolve the previous completed calendar month using the
  configured business timezone.
- Check source readiness and required historical coverage.
- Generate features using approved normalized sources.
- Perform required PII decryption and validation.
- Validate the consolidated feature snapshot.
- Persist only when explicitly authorized.
- Publish the validated scoring date and exact committed
  feature Delta version for downstream scoring.

Do not introduce automatic fallback to arbitrary latest
snapshots or unvalidated Delta versions.

A preview generation run with feature_write_enabled=false
must not publish a newly generated snapshot as persisted
or ready for downstream scoring.


12. EXISTING DATABRICKS JOB INTEGRATION
======================================

Preserve the existing two-task architecture:

Existing job:
job_mscs_mrt_batch_scoring_3month_dev

Task 1:
mrt_feature_preparation

Notebook:
06_ml_mscs_mrt_feature_batch_job.ipynb

Internal operations:

- Resolve feature mode and snapshot date.
- Read approved source tables when generating features.
- Perform conditional PII decryption.
- Validate decryption.
- Generate consolidated features.
- Validate feature snapshot.
- Persist snapshot only when authorized.
- Publish validated snapshot metadata.

Task 2:
mrt_batch_scoring

Notebook:
06_ml_mscs_mrt_batch_scoring_job.ipynb

Task 2 must run only after successful completion of
Task 1 and receipt of a validated, usable snapshot handoff.

Preserve the existing feature_task_handoff_enabled parameter
and existing task-value references.

Preserve publication of:

- snapshot_status
- scoring_date
- feature_delta_version
- feature_table
- eligible_account_count
- monthkey
- run_id

Keep the existing standalone batch scoring notebook
functional without Task 1.

Do not add separate decryption or decryption validation
Databricks tasks.

Do not create a separate competing scoring job.

Do not modify the existing Databricks job definition,
deploy the job or enable its schedule in this task.


13. FILE RESPONSIBILITIES
=========================

Use the following intended separation of responsibilities,
subject to the actual existing code architecture:

ml_mscs_mrt_config.py

- Static normalized source mappings.
- Environment-specific PII configuration.
- Default decryption flag.

01_ml_mscs_mrt_feature_batch_utils.py

- Reusable integration wrapper around Sai's framework.
- Runtime initialization only when required.
- Strict configuration parsing where appropriate.

02_ml_mscs_mrt_feature_batch_generation.py

- Conditional PII decryption before feature generation.
- Reuse of existing consolidated feature modules.

04_ml_mscs_mrt_feature_batch_validation.py

- Reusable decryption validation.
- Structured aggregate validation results.

05_ml_mscs_mrt_feature_batch_execution.py

- Propagate configuration.
- Orchestrate decryption and validation.
- Enforce failure handling and persistence safety gates.

06_ml_mscs_mrt_feature_batch_job.ipynb

- Expose the PII decryption flag.
- Pass resolved runtime parameters.
- Print sanitized validation summaries.

ml_mscs_mrt_contribution_features.py

- Consume the appropriately prepared source DataFrame.
- Preserve existing feature calculations.

ml_mscs_mrt_consolidated_features.py

- Pass required prepared input only if necessary.

Modify existing modules only where required.

Do not modify scoring modules unless an actual integration
compatibility issue is identified.

Leave Sai's pii_framework files unchanged.

Preserve the current numbered feature_batch and batch
scoring file naming conventions.


14. ONE-TIME DECRYPTION TEST PLAN
=================================

Provide a separate manual development test plan for use
after secret scope permission is granted.

Do not add this as a permanent Databricks workflow task.

Use Sai's approved encryption and decryption framework
with synthetic, non-customer data and an approved test
configuration.

Validate:

- Known plaintext encryption and decryption round trip.
- Exact equality with the original synthetic plaintext.
- Multiple representative synthetic description values.
- NULL handling.
- Empty value handling.
- Invalid ciphertext handling.
- Incorrect key failure where safely supported using
  approved test keys.
- Preservation of source schema and record identity.

Do not use unauthorized secret references or modify the
production encryption key for negative testing.

In addition, identify an approved method to compare the
actual normalized source's derived contribution feature
results against equivalent authorized plaintext data.

A synthetic round-trip test alone does not prove that the
actual source table is using the expected encryption key
or business mappings.

Report only aggregate validation results for real data.

Do not print raw customer ciphertext or plaintext.

Do not execute these live tests now.


15. LOCAL TESTING REQUIREMENTS
==============================

Add or extend isolated automated tests using mocks or
synthetic fixtures and the existing test conventions.

Cover at least:

1. Default PII decryption flag is false.

2. Valid and invalid Boolean parameter parsing.

3. GENERATE with decryption enabled invokes the approved
   framework with the correct source and target column.

4. GENERATE with an approved plaintext source and
   decryption disabled follows the normal feature flow.

5. Known encrypted source with decryption disabled fails
   rather than processing ciphertext.

6. REUSE does not import or invoke the framework and does
   not retrieve secrets, regardless of the flag.

7. Mocked secret permission-denied failure.

8. Mocked invalid ciphertext or decryption failure.

9. NULL preservation validation.

10. Unexpected NULL, record count, schema or record
    grain validation failure.

11. Decrypted source is consumed by the contribution
    feature path without a second encrypted source read.

12. Validation failure prevents persistence and successful
    snapshot publication.

13. Preview mode does not persist a feature snapshot or
    publish an uncommitted version for downstream scoring.

14. Sensitive values are not included in validation logs.

15. Existing MANUAL + REUSE and standalone scoring
    configuration remain compatible.

Run applicable local unit tests, Python syntax checks and
notebook JSON/code-cell syntax checks.

Do not install additional local packages.

If PySpark, Databricks runtime or other dependencies are
unavailable, report the missing tests as pending.

Do not claim runtime validation based only on mocks or
syntax checks.


16. DEVELOPMENT SAFETY
======================

Do not:

- Deploy changes to Databricks.
- Execute Databricks jobs.
- Retrieve actual secrets.
- Execute live decryption.
- Execute feature generation against live tables.
- Execute scoring or model training.
- Write, create, truncate, overwrite or drop tables.
- Change approved business feature definitions.
- Change model input schema.
- Change scoring thresholds or churn risk bands.
- Change existing model artifacts.
- Change the existing scoring output mapping.
- Modify business approval or evidence controls.
- Perform Phase 2 file renaming.
- Commit or push changes automatically.

Preserve existing uncommitted Phase 1 work.

Do not reset or overwrite unrelated user changes.

Keep modifications minimal and consistent with the
existing project architecture.


17. REQUIRED FINAL DELIVERABLE
===============================

After implementation, provide a concise report containing:

1. List of modified files and purpose of each change.

2. Exact PII configuration added, excluding secret values.

3. Summary of source layer and normalized table mapping
   changes.

4. End-to-end execution flow for conditional decryption
   and validation.

5. Confirmation that the decrypted DataFrame is actually
   consumed by contribution feature engineering.

6. Confirmation that raw decrypted customer values are
   not written to persistent storage or logs.

7. Example aggregate PII validation summary.

8. Local test results with actual passed and failed counts.

9. Normalized source schema mappings that remain
   unverified.

10. Remaining runtime and secret permission dependencies.

11. Exact Databricks job parameter examples for:

    A. MANUAL + REUSE historical smoke test.

    B. MANUAL + REUSE historical full dry run.

    C. MANUAL + GENERATE with PII decryption enabled
       and feature persistence disabled.

    D. MANUAL + GENERATE with authorized feature
       persistence.

    E. AUTO + GENERATE monthly automation.

12. Confirmation that the existing working scoring
    pipeline and historical snapshot functionality
    have been preserved, specifying what was tested
    and what remains unverified.

13. A short deployment and runtime validation checklist.

Keep the final report concise.

Implement the required changes now.
Do not stop after creating an implementation plan.
