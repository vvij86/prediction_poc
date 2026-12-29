Act as a senior Databricks ML/MLOps engineer and implement
Phase 1 of our Member Retention Analytics pipeline automation.

OBJECTIVE:

Automate the existing feature engineering pipeline and
integrate it with the existing, successfully validated
Databricks batch scoring job.

Support both manual historical snapshot testing and future
automatic monthly feature generation and scoring.

Complete source-code review, implementation, integration,
static validation and deployment instructions in one pass.

Be token-efficient. Avoid repeated discovery, unnecessary
refactoring, duplicate implementations and verbose
intermediate explanations.

============================================================
1. WORKSPACE SCOPE AND DEVELOPMENT INSTRUCTIONS
============================================================

Use the notebook/ folder as the primary implementation scope.

- Read and follow .github/copilot-instructions.md.
- Inspect existing feature engineering and scoring modules.
- Access resources/, databricks.yml, src/ and tests/ only
  where necessary for job integration, dependencies,
  deployment configuration or validation.
- Do not scan unrelated folders, large datasets, historical
  execution logs or generated artifacts.
- Follow the explicit naming convention defined in this prompt.
- Do not search for additional naming convention documents.

This task is exclusively Phase 1:

Automated Feature Engineering and Batch Scoring Integration.

Repository-wide file naming refactoring will be performed
separately in Phase 2.

============================================================
2. EXISTING IMPLEMENTATION AND VALIDATED BASELINE
============================================================

Existing Databricks Job:

job_mscs_mrt_batch_scoring_3month_dev

Existing scoring notebook:

06_ml_mscs_mrt_batch_scoring_job.ipynb

Existing batch scoring modules:

01_ml_mscs_mrt_batch_security_utils.py
02_ml_mscs_mrt_batch_scoring.py
03_ml_mscs_mrt_batch_output.py
04_ml_mscs_mrt_batch_validation.py
05_ml_mscs_mrt_batch_execution.py

Existing persistent feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Existing provisional DEV model output table:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

Existing reference output table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output

The reference output table must remain read-only.

Validated scoring configuration:

- Environment: DEV
- Scoring date: 2025-10-31
- Monthkey: 202510
- Feature Delta version: 31
- Eligible accounts: 842259
- Model: Existing 3-month XGBoost DEV candidate
- Expected booster features: 546
- Expected transformed feature slots: 546
- Candidate SHAP enabled

SUCCESSFULLY COMPLETED RUNTIME VALIDATIONS:

- SMOKE_TEST execution
- FULL_DRY_RUN execution through Databricks Job
- FULL_WRITE execution through Databricks Job
- Full-volume scoring of 842259 accounts
- Candidate SHAP generation
- Independent population coverage validation
- Output schema validation
- Initial DEV provisional output persistence
- Same-month dry-run MERGE planning
- Same-month FULL_WRITE persistence
- Audit timestamp refresh
- Record count preservation
- Duplicate prevention

Actual post-FULL_WRITE SQL validation:

monthkey = 202510
total_records = 842259
unique_accounts = 842259
duplicate_records = 0

Delta history confirms subsequent MERGE operations.

The FULL_DRY_RUN plan reported:

planned_updates = 842259
planned_inserts = 0

The FULL_WRITE job completed successfully and the post-write
table count remained unchanged with zero duplicates.

Do not present planned MERGE metrics as confirmed actual
operationMetrics unless those metrics are available.

The existing batch scoring implementation is now a
runtime-validated technical DEV baseline.

Preserve this working baseline.

Do not unnecessarily refactor or rewrite scoring modules.

Final business approval, approved model promotion,
automated feature generation and complete monthly
orchestration remain separate activities.

Existing scoring execution modes:

- SMOKE_TEST
- FULL_DRY_RUN
- FULL_WRITE
- RERUN_VALIDATION

Existing snapshot modes:

- MANUAL
- AUTO

Preserve existing standalone scoring behaviour.

============================================================
3. MANDATORY NAMING CONVENTION
============================================================

Use the following explicitly defined naming convention.

General pattern:

<sequence>_ml_mscs_mrt_<functional_group>_<responsibility>

Rules:

- Use independent two-digit sequences starting from 01
  for each functional group.
- Preserve the ml_mscs_mrt prefix.
- Use feature_batch as the functional group identifier for
  automated batch feature engineering.
- Retain the existing batch scoring 01-06 sequence.
- Do not rename existing files during Phase 1.

Proposed feature automation modules:

01_ml_mscs_mrt_feature_batch_utils.py

    Shared orchestration utilities, configuration validation,
    snapshot resolution and helper functions.

02_ml_mscs_mrt_feature_batch_generation.py

    Invocation and orchestration of the existing reusable
    feature engineering modules.

03_ml_mscs_mrt_feature_batch_output.py

    Controlled feature persistence, committed Delta version
    identification and snapshot publication.

04_ml_mscs_mrt_feature_batch_validation.py

    Source readiness, feature schema, population, duplicate,
    snapshot and persistence validation.

05_ml_mscs_mrt_feature_batch_execution.py

    Parameterised feature batch execution entry point.

06_ml_mscs_mrt_feature_batch_job.ipynb

    Streamlined Databricks feature batch execution notebook.

The naming and modular architecture must resemble the
existing batch scoring 01-06 architecture.

Create only the modules that are genuinely required.

Do not create empty or redundant files merely to complete
the numbering sequence.

The two independent job notebooks are:

06_ml_mscs_mrt_feature_batch_job
06_ml_mscs_mrt_batch_scoring_job

The feature job must execute before the scoring job through
Databricks task dependencies.

PHASE 2 IS OUT OF SCOPE:

Existing core feature engineering, model development and
QA files will later be refactored into independent groups:

- feature_core
- model_dev
- qa

Each group will have its own independent 01-based sequence.

Do not implement these renames in Phase 1.

============================================================
4. REUSE EXISTING CORE FEATURE ENGINEERING MODULES
============================================================

Inspect and reuse the existing feature engineering modules,
including those relevant to monthly inference:

- ml_mscs_mrt_config.py
- ml_mscs_mrt_historical_coverage.py
- ml_mscs_mrt_historical_snapshots.py
- ml_mscs_mrt_base_population.py
- ml_mscs_mrt_account_profile_features.py
- ml_mscs_mrt_contribution_features.py
- ml_mscs_mrt_rollover_features.py
- ml_mscs_mrt_investment_valuation.py
- ml_mscs_mrt_investment_features.py
- ml_mscs_mrt_insurance_features.py
- ml_mscs_mrt_campaign_features.py
- ml_mscs_mrt_helpline_features.py
- ml_mscs_mrt_third_party_authority_features.py
- ml_mscs_mrt_web_engagement_features.py
- ml_mscs_mrt_consolidated_features.py
- ml_mscs_mrt_feature_validation.py

Identify their actual execution entry points and dependencies.

Only invoke modules required by the current inference
feature contract.

Do not assume filename order represents execution order.

Reuse existing SQL, transformations, feature definitions,
population rules and consolidation logic.

Do not implement a second independent feature engineering
pipeline.

Preserve existing:

- Account-level feature grain
- Historical population rules
- Eligibility and exclusion rules
- Feature lookback windows
- Behavioural feature definitions
- Missing and negative value handling
- Categorical handling
- Point-in-time calculations
- Feature schema
- Training and inference feature compatibility
- Feature ordering and transformed model slot compatibility

Never use AccountSummary.reportingDate for historical
filtering or ordering.

Preserve fundJoinDate-based eligibility and approved
historical population rules.

Do not introduce future information or target leakage.

Do not execute target-label generation, temporal splitting,
model training or model tuning as part of monthly inference.

If existing feature modules require minimal functional
changes to support a single scoring snapshot, preserve
their existing historical execution behaviour.

============================================================
5. REUSE EXISTING PERSISTENT FEATURE TABLE
============================================================

Use the same existing feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Inspect its actual:

- Publisher and persistence mechanism
- Schema
- Key columns
- Snapshot grain
- Partitioning
- Historical snapshot representation
- Feature contract

Do not create a duplicate feature data table.

Do not change the existing feature schema or business
definitions.

Automated feature generation must:

- Generate only the requested scoring snapshot.
- Preserve every other historical snapshot.
- Preserve the existing feature schema and grain.
- Prevent duplicate account/snapshot keys.
- Validate the complete eligible account population.
- Validate mandatory fields and feature contracts.
- Persist only the requested snapshot when authorized.
- Capture the exact committed feature Delta version.
- Verify the persisted snapshot before scoring.

Avoid destructive full-table overwrite, truncation or
regeneration of all historical snapshots.

If the existing publisher only supports full-history
processing or destructive overwrite, introduce the minimum
necessary safe single-snapshot persistence capability.

Same-month feature regeneration must be controlled.

Do not silently overwrite existing historical snapshots.

Require explicit feature write authorization and explicit
existing-snapshot replacement authorization where applicable.

============================================================
6. MANUAL AND AUTOMATIC EXECUTION MODES
============================================================

Introduce an independent orchestration parameter:

feature_mode:
- REUSE
- GENERATE

Default:
REUSE

Preserve the existing:

snapshot_mode:
- MANUAL
- AUTO

Default:
MANUAL

Feature execution mode must remain independent of the
scoring execution mode.

Support the following four execution combinations:

------------------------------------------------------------
SCENARIO A: MANUAL + REUSE
------------------------------------------------------------

Purpose:

DEV and QA testing using existing historical snapshots.

Example:

feature_mode = REUSE
snapshot_mode = MANUAL
scoring_date = 2025-10-31
feature_delta_version = 31

Behaviour:

- Do not regenerate features.
- Do not write to the feature table.
- Read the requested feature table at the explicitly
  pinned Delta version.
- Verify the requested scoring snapshot exists.
- Validate schema, duplicate keys, eligible population
  coverage and model feature compatibility.
- Pass the validated scoring date and Delta version
  to the existing scoring task.

Expected October 2025 population:

842259 accounts.

This must remain the default development mode.

Allow other valid historical scoring dates and their
corresponding pinned feature versions.

Do not hardcode October 2025 population or dates into
general feature orchestration logic.

------------------------------------------------------------
SCENARIO B: MANUAL + GENERATE
------------------------------------------------------------

Purpose:

Test feature generation for a specific historical month.

Inputs:

- Explicit scoring_date
- Explicit feature write authorization
- Explicit existing-snapshot replacement authorization
  where applicable

Behaviour:

- Verify source readiness for the requested snapshot.
- Generate only the requested month's features.
- Reuse existing feature engineering modules.
- Validate the candidate feature population and schema.
- Persist into the existing feature table when authorized.
- Verify the persisted feature snapshot.
- Identify its exact committed Delta version.
- Publish validated snapshot metadata.
- Pass the resolved date and feature version to scoring.

Do not reuse a stale caller-supplied feature Delta version
for newly generated features.

If feature persistence is disabled, support a non-writing
candidate validation or preview where feasible.

Do not publish an uncommitted candidate as a usable
persistent scoring snapshot.

Do not execute downstream scoring against newly generated
features until a validated persistent version is available.

------------------------------------------------------------
SCENARIO C: AUTO + GENERATE
------------------------------------------------------------

Purpose:

Future scheduled monthly feature generation and scoring.

Behaviour:

- Resolve the previous calendar month-end.
- Use the configured business timezone.
- Default timezone: Australia/Sydney.
- Resolve the snapshot date once per job run.
- Verify source readiness and completeness.
- Generate only the resolved month's features.
- Validate schema, population and feature contract.
- Persist when explicitly authorized.
- Identify the exact committed feature Delta version.
- Publish validated feature snapshot metadata.
- Pass the same snapshot date and version to scoring.

Do not silently fall back to the latest available month
or latest feature Delta version.

If expected source data is unavailable or incomplete,
fail clearly and prevent downstream scoring.

------------------------------------------------------------
SCENARIO D: AUTO + REUSE
------------------------------------------------------------

Purpose:

Automatically score an existing validated monthly feature
snapshot without regenerating features.

Behaviour:

- Automatically resolve the expected scoring snapshot date.
- Require an existing validated published feature snapshot
  for that exact date.
- Do not regenerate or modify features.
- Reject missing, ambiguous or unpublished snapshots.
- Pass the validated feature version to scoring.

Support this through the existing AUTO resolver contract
where compatible.

============================================================
7. INDEPENDENT FEATURE AND SCORING WRITE CONTROLS
============================================================

Feature-table persistence and model-output persistence must
have independent authorization controls.

Introduce a consistent feature write parameter:

feature_write_enabled = false

Provide a separate existing-snapshot replacement control
where required.

Feature writes must be disabled by default.

Preserve the existing scoring write controls:

write_enabled = false
persistence_mode = DRY_RUN
persistence_scope = DEV_PROVISIONAL

A feature GENERATE request must not automatically enable
scoring-output persistence.

A scoring FULL_WRITE request must not automatically enable
feature generation or feature-table writes.

If feature writes are disabled, no feature table creation,
overwrite, insert, update, delete or MERGE may occur.

Preserve all existing permission, authorization and
evidence safeguards.

============================================================
8. SNAPSHOT REGISTRY AND DELTA VERSION HANDOFF
============================================================

Inspect the existing AUTO snapshot resolver and registry
contract used by the batch scoring implementation.

Reuse the existing supported snapshot registry contract.

Do not invent incompatible registry columns or statuses.

The feature preparation task must resolve or publish:

- Validated scoring date
- Month key
- Feature table identifier
- Exact feature Delta version
- Validated eligible account count
- Snapshot validation status
- Publication status
- Execution/run identifier
- Relevant audit metadata

Publish a feature snapshot as eligible for scoring only
after required persistence and post-write validation succeed.

Identify the exact feature Delta commit corresponding to
the current feature generation operation.

Do not blindly use the latest table version.

Account for automatic maintenance commits and concurrent
change risks where relevant.

Use Databricks task values and the existing snapshot
registry as appropriate for job orchestration.

Scoring must consume the exact validated feature date and
version produced by the feature preparation task.

Do not independently resolve different scoring dates
between feature generation and scoring within one job run.

Preserve standalone MANUAL scoring compatibility.

Review the existing scoring CLI argument contract.

If scoring AUTO mode rejects explicit scoring-date or
feature-version arguments, integrate through the existing
supported AUTO resolver or a validated pinned MANUAL
scoring invocation.

Clearly distinguish job-level AUTO date resolution from
downstream scoring invocation mode where necessary.

Do not weaken snapshot validation.

Review Databricks job and task parameter precedence.

Prevent static job parameters such as feature Delta version
31 from overriding an upstream-generated feature version.

Do not allow a failed or stale task-value handoff to cause
scoring against an unrelated snapshot.

If the required snapshot registry metadata table does not
already exist:

- Make its name environment-configurable.
- Follow the existing resolver's expected schema.
- Require unambiguous validated PUBLISHED snapshots.
- Provide its DDL or deployment definition.
- Do not execute the DDL during implementation.
- Do not fabricate publication evidence or registry entries.

Do not create a duplicate feature data table.

============================================================
9. FEATURE BATCH EXECUTION NOTEBOOK
============================================================

Create:

06_ml_mscs_mrt_feature_batch_job.ipynb

Keep the notebook streamlined and consistent with the
existing batch scoring notebook.

Suggested structure:

Cell 1:
Required runtime dependencies, only where necessary.

Cell 2:
Runtime restart or environment setup, only where required.

Cell 3:
Runtime verification, configuration defaults and
deployment module path resolution.

Cell 4:
Job parameters, feature mode validation, snapshot
validation and feature write controls.

Cell 5:
Invoke the feature batch execution entry point exactly once
and publish validated task values.

Do not force five cells if fewer are sufficient.

Reuse existing runtime dependencies.

Avoid unnecessary package installations and Python restarts.

Use deployment-compatible module paths.

Do not rely on Path.cwd() or stale interactive notebook state.

Ensure imports resolve to the intended deployed modules.

Do not include:

- Development experiments
- Model training or tuning
- Historical target-label generation
- Destructive SQL
- Unrelated validation cells
- Duplicate execution paths

Provide structured execution summaries including:

- Feature mode
- Snapshot mode
- Scoring date
- Feature table
- Feature Delta version
- Eligible population count
- Candidate feature count
- Validation results
- Feature write performed
- Published snapshot status
- Execution duration
- Failure reason, if applicable

============================================================
10. INTEGRATE WITH EXISTING DATABRICKS JOB
============================================================

Reuse the existing job:

job_mscs_mrt_batch_scoring_3month_dev

Do not create another independent scoring job.

Proposed job task structure:

------------------------------------------------------------
TASK 1:
mrt_feature_preparation
------------------------------------------------------------

Notebook:

06_ml_mscs_mrt_feature_batch_job

Responsibilities:

- Resolve feature and snapshot modes.
- REUSE: Validate existing features without feature writes.
- GENERATE: Execute existing feature engineering modules,
  validate and persist only when authorized.
- Resolve validated feature snapshot metadata.
- Supply the exact scoring date and feature Delta version.

------------------------------------------------------------
TASK 2:
mrt_batch_scoring
------------------------------------------------------------

Notebook:

06_ml_mscs_mrt_batch_scoring_job

Dependency:

Successful completion of mrt_feature_preparation.

Responsibilities:

- Consume validated date/version metadata from Task 1.
- Load the existing configured model.
- Execute scoring exactly once per job.
- Generate candidate SHAP explanations.
- Generate predictions, risk bands and model metadata.
- Apply existing scoring validation and persistence controls.

Do not duplicate the existing scoring execution implementation.

Modify the existing scoring notebook or its parameter
adapter only if required for safe task-value integration.

Preserve its standalone scoring functionality.

Do not rewrite the runtime-validated FULL_WRITE implementation.

------------------------------------------------------------
TASK 3:
mrt_output_validation
------------------------------------------------------------

Dependency:

Successful completion of mrt_batch_scoring.

For DRY_RUN:

- Validate scoring results and population.
- Verify no model-output write occurred.
- Validate planned persistence metrics where applicable.

For APPLY:

- Verify actual write completion.
- Verify actual MERGE metrics.
- Verify account/month key uniqueness.
- Verify expected population coverage.
- Verify historical month preservation.

Reuse existing post-scoring validation functions.

Do not unnecessarily create a separate validation notebook
or task if the existing scoring path already provides
sufficient post-execution validation.

Report the chosen design.

The scoring task must not run if feature preparation fails
or cannot supply a validated persistent feature snapshot.

Inspect existing job definitions under resources/ or related
Databricks bundle configuration files.

If the existing job is repository-managed:

- Update its existing job definition.
- Preserve unrelated job settings, cluster configuration,
  permissions and notifications.

If the existing job is UI-managed and no repository
definition exists:

- Provide exact task creation instructions.
- Provide task dependency settings.
- Provide job/task parameter mappings.
- Provide actual Databricks dynamic value references.
- Provide actual task-value keys from the implementation.

Do not introduce a competing scoring job definition.

Do not deploy, execute or activate the live job schedule.

============================================================
11. SAFE DEVELOPMENT DEFAULTS
============================================================

Use the following safe development configuration:

environment = DEV

feature_mode = REUSE

snapshot_mode = MANUAL

scoring_date = 2025-10-31

feature_delta_version = 31

feature_write_enabled = false

execution_mode = SMOKE_TEST or FULL_DRY_RUN

write_enabled = false

persistence_mode = DRY_RUN

persistence_scope = DEV_PROVISIONAL

output_catalog = mer_wealth_dev

output_schema = mer_wealth_mra_mlops

output_table = mlchurnoutput_provisional_dev

business_timezone = Australia/Sydney

input_mode = FEATURE_TABLE

source_layer = BRONZE

expected_booster_features = 546

expected_slot_count = 546

Preserve the existing evidence file configuration.

Do not invent an actual snapshot registry table name.

Keep maximum concurrent job runs at one initially.

Keep automatic scheduling disabled.

Do not leave feature or scoring persistence enabled by
default after development testing.

============================================================
12. PRESERVE EXISTING RUNTIME-VALIDATED SCORING SAFEGUARDS
============================================================

Preserve all existing working scoring controls:

- DEV_PROVISIONAL destination restrictions
- BUSINESS_RELEASE authorization requirements
- Destination allowlist
- Owner-reviewed evidence validation
- Candidate model status checks
- Model-version validation
- Candidate SHAP validation
- Independent population coverage validation
- Mandatory field and schema validation
- Pinned feature Delta version validation
- Persistence scope propagation into OutputConfig
- Automatic OPTIMIZE maintenance handling
- MERGE condition using accountID + monthkey
- Historical month preservation
- Duplicate-key rejection
- Explicit APPLY and write-enabled controls

Recent fixes for persistence-scope propagation,
population coverage on write paths and automatic OPTIMIZE
handling are part of the existing working implementation.

Do not remove, weaken or unnecessarily refactor these fixes.

Do not change:

- Model algorithm
- Existing model artifact
- Prediction threshold
- SHAP business logic
- Risk band derivation
- Existing output field definitions

Do not promote the DEV candidate model to Champion.

Do not write to the final BUSINESS_RELEASE output table.

============================================================
13. STATIC AND NON-WRITING VALIDATION
============================================================

Run all feasible static and non-writing tests.

Verify:

- Python syntax
- Module import compatibility
- Explicit naming convention compliance
- No circular dependencies
- Existing feature module interface compatibility
- Existing scoring CLI compatibility
- Standalone scoring compatibility
- MANUAL + REUSE execution routing
- MANUAL + GENERATE execution routing
- AUTO + GENERATE execution routing
- AUTO + REUSE routing, if supported
- Automatic previous-calendar-month-end resolution
- Missing snapshot rejection
- Invalid feature Delta version rejection
- Incomplete population rejection
- Duplicate-key rejection
- Feature write authorization
- Scoring write authorization
- Existing-snapshot replacement controls
- Snapshot registry contract compatibility
- Job parameter precedence
- Feature-to-scoring task-value handoff
- Downstream failure propagation

Use mocks or isolated non-writing tests wherever possible.

Do not install unnecessary local dependencies.

Clearly distinguish:

- Static syntax checks
- Unit/mock tests
- Actual Databricks runtime validation

Do not claim runtime validation success for tests that
have not been executed.

============================================================
14. RUNTIME VALIDATION PLAN
============================================================

Provide complete copy-paste job parameter JSON using the
actual implemented parameter names for the following tests.

TEST 1:

MANUAL + REUSE + SMOKE_TEST

- Snapshot: 2025-10-31
- Delta version: 31
- Existing historical features reused
- Feature writes disabled
- Model-output writes disabled

TEST 2:

MANUAL + REUSE + FULL_DRY_RUN

- Snapshot: 2025-10-31
- Delta version: 31
- Expected population: 842259
- Feature writes disabled
- Model-output writes disabled
- Full-volume scoring regression validation against
  the previously successful baseline

TEST 3:

MANUAL + GENERATE

- Select a confirmed available test snapshot
- Explicit feature persistence authorization
- No unauthorized historical snapshot replacement
- Model-output writes disabled
- Validate generated snapshot and committed version
- Verify scoring consumes the exact generated version

TEST 4:

AUTO + GENERATE

- Automatic previous-calendar-month-end resolution
- Source readiness validation
- Explicit feature persistence authorization
- Model-output writes disabled
- Validate snapshot publication and version handoff

TEST 5:

AUTO + REUSE, if supported

- Automatically resolve scoring date
- Require existing validated published features
- Feature writes disabled
- Model-output writes disabled

TEST 6:

Authorized end-to-end FULL_WRITE

- Validated feature snapshot
- Valid existing DEV owner-reviewed evidence
- FULL_WRITE
- APPLY
- DEV_PROVISIONAL
- Verify actual MERGE metrics
- Verify complete account population
- Verify zero duplicate records
- Verify historical preservation

TEST 7:

Rerun and failure validation

- No duplicate feature snapshot keys
- No duplicate model output keys
- Historical feature snapshots preserved
- Historical scoring output preserved
- Invalid snapshots prevent downstream scoring
- Failed feature preparation prevents scoring

Do not execute these live runtime tests during implementation.

============================================================
15. STRICT IMPLEMENTATION RESTRICTIONS
============================================================

Do not:

- Rename existing feature engineering files.
- Rename existing model development files.
- Rename existing scoring files.
- Rename existing QA or validation files.
- Perform Phase 2 repository-wide naming refactoring.
- Modify unrelated files.
- Duplicate existing feature engineering logic.
- Create redundant persistent feature data tables.
- Change existing feature business definitions.
- Change the existing model output schema.
- Retrain, tune, register or promote models.
- Run live feature generation.
- Run live scoring.
- Perform live database writes.
- Create, truncate, drop or alter live database tables.
- Overwrite historical snapshots.
- Bypass approval, evidence or security safeguards.
- Modify approval or evidence contents.
- Execute snapshot registry DDL.
- Deploy bundle changes.
- Create or activate live job schedules.
- Invent source tables, registry names, CLI arguments or
  configuration parameters without implementing and
  validating their contracts.

If a critical requirement cannot be established safely,
report the specific blocker and complete remaining
independent safe implementation work without guessing.

============================================================
16. FINAL DELIVERABLE
============================================================

Apply the required implementation changes directly to
the repository.

Do not merely describe the proposed implementation
without creating the necessary code and configuration files.

Return one concise implementation report containing:

1. Existing feature engineering modules reused.

2. New feature_batch files created.

3. Existing files modified and justification.

4. Explicit naming convention compliance.

5. Confirmation that Phase 2 file naming refactoring
   was not performed.

6. Confirmation that the existing runtime-validated
   scoring baseline has been preserved.

7. Existing persistent feature table reuse and
   snapshot-scoped persistence behaviour.

8. Supported manual and automatic execution combinations.

9. Final Databricks Job task dependency structure.

10. Actual job parameter, task parameter and task-value
    mappings.

11. Snapshot registry requirements and deployment
    prerequisites.

12. Complete copy-paste job parameter JSON for the
    supported execution scenarios.

13. Static and non-writing test results.

14. Remaining Databricks runtime validation requirements.

15. Exact deployment and execution instructions.

16. Final resulting file structure showing new and
    modified files only.

Keep the final report concise and implementation-focused.

Do not reproduce entire unchanged source files in the
response.

The objective is to complete Phase 1 using:

- Existing reusable feature engineering modules
- Existing persistent feature table
- Existing runtime-validated batch scoring pipeline
- Existing Databricks scoring job
- Independent feature_batch naming sequence
- Manual historical snapshot testing capability
- Automatic monthly feature generation capability
- Validated snapshot and feature Delta version handoff

Preserve all existing business, model and persistence
safeguards.
