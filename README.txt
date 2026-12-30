Proceed with Phase 2 of the existing Member Retention
Analytics automated feature preparation and batch
scoring implementation.

Follow .github/copilot-instructions.md and all
existing project conventions.

==================================================
1. CONFIRMED RUNTIME PROGRESS
==================================================

The existing Databricks job:

job_mscs_mrt_batch_scoring_3month_dev

has successfully completed both:

- Integrated SMOKE_TEST
- Integrated FULL_DRY_RUN

Task dependency:

mrt_feature_preparation
    -> mrt_batch_scoring

The native Databricks task-value handoff mechanism
has been successfully verified at runtime.

Historical snapshot:

- scoring_date: 2025-10-31
- feature_delta_version: 31
- feature_mode: REUSE
- source_layer: LANDING
- eligible accounts: 842259
- candidate features: 92
- model input features: 82
- transformed model slots: 546

Full dry-run scoring results:

- Model: XGBoost
- Prediction horizon: 3 months
- Classification threshold: 0.64
- Scored accounts: 842259
- Predicted churners: 68346
- Predicted non-churners: 773913
- Predicted churn rate: approximately 8.11%

These aggregate prediction counts match the
previous standalone full-population scoring run.

No table writes were performed in this dry run.

Do not disturb the validated workflow.

==================================================
2. FINAL SOURCE STRATEGY
==================================================

LANDING remains the existing source for:

- Historical feature engineering
- Training
- Retraining on historical tactical data
- Ground truth generation
- Historical model development and validation

NORMALIZED is the intended source for:

- Monthly operational feature generation
- Automated batch scoring feature preparation

Existing scoring must consume the validated
persisted feature snapshot.

Do not globally replace LANDING with NORMALIZED.

Source schemas:

LANDING:
mer_wealth_dev.mer_wealth_landing_edge

NORMALIZED:
mer_wealth_dev.mer_wealth_normalized

Existing feature destination:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Existing DEV provisional scoring output:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

==================================================
3. IMPLEMENTATION SCOPE
==================================================

Create a dedicated, read-only Databricks notebook:

ml_mscs_mrt_normalized_source_validation.ipynb

Follow the existing notebook initialization and
module import conventions.

Reuse centralized source mappings already defined
in the existing project.

Do not duplicate business logic or create a
second independent feature engineering pipeline.

This notebook is for DEV validation only.

Keep it separate from the existing automated job.
Do not add it as a permanent scheduled task.

==================================================
4. SOURCE TABLE AND COLUMN VALIDATION
==================================================

Inspect the actual dependencies used by the
consolidated 92-feature engineering pipeline.

Identify every required LANDING source table,
its corresponding NORMALIZED table and all
columns actually consumed.

Validate at runtime:

- Table existence
- Read access
- Required columns
- Column name differences
- Data type compatibility
- Account identifier mapping
- Record grain
- Nullability
- Duplicate keys where uniqueness is expected
- Historical date coverage
- Required lookup and reference-table mappings
- Audit column differences

Do not assume identical table names or schemas.

Do not invent source mappings.

If a mapping is unknown, report NOT_VERIFIED.

Pay particular attention to AccountEngagementWeb
and any existing explicitly approved source
exceptions.

Do not silently fall back to LANDING when a
NORMALIZED source is missing.

==================================================
5. LANDING VS NORMALIZED DATA PARITY
==================================================

Compare the relevant sources using equivalent
business date windows and record grains.

Validate:

- Total and date-window-specific row counts
- Distinct accounts
- Required key coverage
- Null counts
- Duplicate counts
- Historical coverage
- Date distributions
- Relevant aggregated amount distributions
- Reference-table business value coverage

For the proposed snapshot date, validate all
lookback periods required by the existing feature
definitions.

Most features may require 12 months, while certain
year-over-year contribution features require
24 months.

Derive exact windows from the existing code.

Do not invent a new historical eligibility rule.

Preserve:

- fundJoinDate eligibility logic
- exitDateRecorded logic
- Existing as_of_date controls
- Existing leakage-prevention rules

Do not use AccountSummary.reportingDate for
historical filtering or ordering.

Make the comparison snapshot date configurable.

Do not assume NORMALIZED contains sufficient
historical coverage for 2025-10-31 merely because
it reportedly contains 36 months of data.

Report differences caused by historical retention,
source refreshes or source transformation
separately from actual mapping defects.

Do not require equal raw row counts when source
transformation legitimately changes record grain.

==================================================
6. PII DECRYPTION VALIDATION
==================================================

The platform team has resolved the previous
decryption permission issue.

An independent Databricks decryption test already
executed successfully on:

mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow

Encrypted column:

inflowSourceDescription

Previous observed before/after metrics:

Total records: 18417692
Non-null records: 17455517
Null records: 962175
Empty records: 0

These aggregate counts matched before and after
decryption.

However, matching aggregate counts alone do not
prove plaintext correctness or business parity.

Reuse Sai's existing PII framework and the existing
project decryption wrapper.

Do not modify the PII framework.

Validate:

- Framework compatibility
- Secret access under the intended job identity
- Successful decryption execution
- Row-count preservation
- Record-grain preservation
- Row-level null preservation
- Unexpected nulls
- Empty decrypted values
- Decryption failures where measurable
- Schema preservation
- Unchanged non-target columns
- Decryption correctness using approved known
  test cases or synthetic round-trip tests where
  supported by the existing framework
- Compatibility with existing contribution
  classification rules

Where approved and a dependable matching record
key exists, compare decrypted NORMALIZED values
against equivalent LANDING plaintext records
inside Spark.

Expose aggregate results only.

Validate that contribution categories and derived
contribution features remain semantically
compatible with the existing feature definitions.

Never display or print:

- Raw encrypted values
- Raw decrypted values
- Encryption keys
- Secrets
- Member identifiers
- Account-level source records
- Sensitive record-level comparison results

Do not persist decrypted raw data.

Do not create temporary or permanent tables
containing decrypted PII.

Use aggregate-only validation output and
appropriately sanitized exceptions.

If a validation cannot be performed reliably,
report NOT_VERIFIED instead of assuming PASS.

==================================================
7. NORMALIZED GENERATION READINESS
==================================================

Inspect the existing readiness controls for:

- NORMALIZED source mappings
- Required column verification
- NORMALIZED web-source readiness
- PII business compatibility

Do not set these flags to true automatically.

Provide actual runtime evidence for each gate.

Prepare recommendations specifying which flags
may be enabled after successful validation and
appropriate review.

Do not enable GENERATE mode in the existing job.

Do not create or migrate a snapshot registry.

Do not invent a registry table name.

Do not write or replace feature snapshots.

==================================================
8. NOTEBOOK STRUCTURE
==================================================

Organize the notebook into clearly separated
sections:

Cell 1:
Configuration, imports and snapshot-date parameter.

Cell 2:
Required source table and column inventory.

Cell 3:
Schema and required-column compatibility.

Cell 4:
Historical coverage, record-grain and data parity.

Cell 5:
PII decryption safety and correctness checks.

Cell 6:
Contribution classification compatibility.

Cell 7:
Consolidated readiness summary and blockers.

Use the existing project mapping and validation
helpers wherever appropriate.

Avoid unnecessary repeated full scans.

Make expensive validation checks configurable
and clearly distinguish sampled checks from
full-population checks.

Avoid caching raw decrypted PII.

Use a bounded diagnostic mode and an explicit
full-validation mode.

The final readiness result must distinguish:

PASS
FAIL
NOT_VERIFIED
SKIPPED

Sampled or skipped validation must not be
reported as full-population approval.

==================================================
9. STRICT SAFETY AND SCOPE
==================================================

Do not modify the existing validated scoring
and feature preparation workflow.

Do not change:

- Feature definitions
- Feature count
- Model input schema
- Existing model artifacts
- Training or retraining logic
- Churn target definition
- Existing source selection behavior
- PII framework
- Task-value handoff
- Job task JSON parameters
- Output persistence controls
- Candidate SHAP controls
- Existing readiness gate defaults

Do not install packages.
Do not execute Databricks jobs.
Do not deploy files.
Do not access live secrets from Copilot.
Do not create, modify or delete database tables.
Do not enable data writes.
Do not schedule jobs.

Allow the notebook to be executed manually
in DEV using existing approved access.

==================================================
10. EXPECTED FINAL REPORT
==================================================

Provide:

1. Files created or modified.
2. Required source tables and feature dependencies.
3. Existing source mappings reused.
4. Notebook cell-by-cell execution instructions.
5. Required cluster configuration.
6. Configurable validation parameters.
7. Expected aggregate-only validation outputs.
8. Local syntax and regression test results.
9. Remaining runtime prerequisites.
10. Steps required after successful validation
    to enable NORMALIZED feature generation.

Do not claim live schema validation, data parity
or decryption correctness before the notebook
is actually executed in Databricks.

Implement the dedicated read-only validation
notebook now, keeping all other pipeline changes
to an absolute minimum.
