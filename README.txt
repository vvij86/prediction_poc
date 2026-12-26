
Implement the next phase of the MSCS MRT (Member Retention
Analytics) project: end-to-end batch scoring, Delta output
persistence and Databricks job orchestration for the
3-month churn prediction model.


1. IMPORTANT WORKSPACE CONTEXT
=============================

The local VS Code workspace contains Python (.py) source
files only.

All execution notebooks, training notebooks, notebook
cells, execution results and runtime variables exist
separately in Databricks.

Do not assume that Databricks notebooks are available
in the local workspace.

Do not depend on notebook cell numbers, notebook session
variables or previously loaded in-memory models.

Apply implementation changes to the actual local
Python source files.

Generate reusable Python scripts suitable for independent
execution in Databricks.

Read and follow .github/copilot-instructions.md before
making any changes.

Inspect the existing MRT Python files, configuration,
feature engineering logic, source mappings, dependencies
and Power BI output generation logic.

IMPORTANT DIRECTORY RESTRICTIONS:

- Do not create new subfolders.
- Do not create a separate batch directory.
- Do not create a separate configuration directory.
- Do not create notebook files.
- Keep newly created Python files in the same existing
  directory as the current MSCS MRT Python scripts.


2. MANDATORY NAMING STANDARD
============================

Follow the naming convention communicated by Sai.

For Databricks object-specific scripts:

<load_sequence>_<actual_object_name>.py

For ML scripts:

<load_sequence>_ml_<purpose>.py

Batch processing must have its own independent sequence
starting from 01.

Include "batch" in every newly created batch processing
Python filename.

Proposed batch processing files:

01_ml_mscs_mrt_batch_security_utils.py

02_ml_mscs_mrt_batch_scoring.py

03_ml_mscs_mrt_batch_output.py

04_ml_mscs_mrt_batch_validation.py

05_ml_mscs_mrt_batch_execution.py

Create only the files that are necessary.

Maintain separate batch sequencing from feature
engineering and model training scripts.

Do not rename existing Python files during this phase.

Existing Python file renaming will be performed as a
separate controlled activity after batch implementation
and validation.

Extend the existing central configuration file:

ml_mscs_mrt_config.py

Do not create another batch configuration file.

IMPORTANT IMPORT COMPATIBILITY:

Python filenames beginning with numbers cannot be
imported using ordinary Python import statements.

Inspect existing supported repository module-loading
patterns.

Use an appropriate maintainable module-loading approach
compatible with Databricks, such as importlib-based
loading where necessary.

Centralize module loading.

Do not generate invalid numeric-prefix import statements.

Ensure the execution entry point resolves dependencies
without relying on the interactive notebook session or
an assumed current working directory.

The numeric prefixes identify batch module sequence.

They do not mean that each module must be independently
executed in numeric order.


3. IMPLEMENTATION OBJECTIVE
===========================

Implement a reusable batch processing workflow supporting:

- Existing Bronze / Landing Edge source tables.
- Existing prepared feature table.
- Existing feature engineering implementation.
- Future configurable Silver source tables.
- Future approved Silver decryption utility.
- Loading an already trained MLflow model.
- Label-free batch inference.
- Existing Power BI-compatible output contract.
- Managed Delta output table creation.
- Safe and idempotent output persistence.
- Batch data quality validation.
- Databricks job orchestration.

Do not train or tune any new model.


4. EXISTING DEV MODEL DETAILS
=============================

Use the following saved MLflow model:

Environment:
DEV

Model name:
XGBOOST_TEMPORAL_CV

MLflow run name:
XGBOOST_TEMPORAL_CV_3M_DEV_CANDIDATE

Model status:
DEV_CANDIDATE_FOR_QA

MLflow experiment ID:
3628553684847737

MLflow run ID:
1f2d5675c7ed478ca55cbdb5eff4f790

Model URI:
runs:/1f2d5675c7ed478ca55cbdb5eff4f790/xgb_temporal_cv_3m_dev_pipeline

Prediction horizon:
3 months

Classification threshold:
0.64

Raw model features:
82

Numeric features:
78

Categorical features:
4

Categorical feature names:

- benefit_class
- benefit_type
- database_code
- member_source

The saved Spark ML PipelineModel contains:

- SQLTransformer
- ImputerModel
- StringIndexerModel
- OneHotEncoderModel
- VectorAssembler
- SparkXGBClassifierModel

The model has already been saved successfully to MLflow.

Model reload verification passed.
Label-free batch inference verification passed.
Model reproduction verification passed.

The model is currently an MLflow run artifact.

It is not registered in Unity Catalog.

Load the complete persisted pipeline using the
appropriate MLflow Spark model-loading API.

Do not reconstruct preprocessing.

Do not fit any pipeline stage.

Do not depend on a previously running Databricks
training notebook or cluster session.

Use saved MLflow artifacts, including:

- dev_candidate_metadata.json
- dev_feature_contract.json
- dev_scoring_contract.json

Resolve and validate the actual artifact contents.

Use the saved feature contract as the source of truth
for model input features and datatypes.

The model score is uncalibrated.

This is a DEV candidate for functional QA testing only.

The business acceptance targets of 60% precision and
70% recall have not been achieved.

Do not mark this model as production approved.


5. CENTRAL CONFIGURATION CHANGES
================================

Inspect and extend:

ml_mscs_mrt_config.py

Introduce a dedicated MRT batch configuration section.

Preserve all existing configurations.

Maintain backward compatibility with existing feature
engineering, ground truth, training and evaluation scripts.

Support configuration for:

- Environment
- Source layer
- Source catalog
- Source schema
- Source table mappings
- Batch input mode
- Feature refresh enabled
- Feature table name
- Optional feature table Delta version
- Scoring as-of date
- Model URI
- Model name
- Model run ID
- Model status
- Model version identifier
- Feature contract artifact path
- Scoring contract artifact path
- Prediction horizon
- Classification threshold
- Reference output table
- Output destination
- Output catalog
- Output schema
- Output table name
- Write enabled
- Decryption enabled
- Future encryption/decryption utility settings
- Batch execution mode
- Batch validation settings

Suggested default configuration:

ENVIRONMENT = "DEV"

SOURCE_LAYER = "BRONZE"

BATCH_INPUT_MODE = "FEATURE_TABLE"

FEATURE_REFRESH_ENABLED = False

PREDICTION_HORIZON_MONTHS = 3

CLASSIFICATION_THRESHOLD = 0.64

OUTPUT_DESTINATION = "DEV_MLOPS"

WRITE_ENABLED = False

DECRYPTION_ENABLED = False

REFERENCE_OUTPUT_TABLE =
"mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output"

Maintain independent configuration switches for:

- Source selection.
- Destination selection.
- Feature refresh.
- Decryption.
- Output writes.
- Batch execution mode.

Changing the source layer must not automatically change
the output destination.

Changing the destination must not automatically change
the source layer.

Avoid hardcoded environment-specific table names outside
central configuration.

The prediction horizon must remain 3 months for this
dedicated batch output workflow.


6. CURRENT BRONZE / LANDING EDGE SOURCE
=======================================

Currently, normalized/Silver environment access is not
available.

Use the existing Bronze / Landing Edge source tables
already configured and used by the MRT implementation.

Inspect existing Python files to identify actual:

- Source catalogs
- Source schemas
- Source tables
- Source column mappings
- Feature engineering dependencies

Do not invent source table names.

Do not create or modify Bronze source tables.

Reuse existing approved:

- Account population logic
- Account eligibility logic
- Historical snapshot logic
- As-of-date logic
- Feature engineering transformations
- Source transformations
- Feature definitions

Do not modify approved business rules.

Do not use AccountSummary.reportingDate for historical
filtering or ordering.

Preserve existing fundJoinDate-based eligibility rules.

Do not modify target churn definitions.

Do not modify ground truth generation.

Batch inference must not depend on ground truth.


7. BATCH INPUT MODES
====================

Support two configurable input modes.


MODE A: FEATURE_TABLE

Use the existing prepared feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

This is the initial DEV batch scoring mode.

Support reproducible DEV testing using:

Scoring as-of date:
2025-10-31

Optional Delta version:
31

The Delta version must be configurable and optional.

Use the specified Delta version only when explicitly
configured.

Read only the requested scoring snapshot.

Do not assume the feature input population is identical
to the labeled model TEST population.

Batch scoring is label-free.


MODE B: SOURCE_REFRESH

Reuse existing feature engineering implementation to
generate or refresh features for the requested scoring
snapshot from the configured source layer.

After feature generation, perform batch scoring using
the resulting feature dataset.

Inspect and reuse existing Python execution entry points.

Do not duplicate feature engineering logic.

Do not unnecessarily regenerate the complete historical
feature dataset for a single scoring date.

Do not overwrite unrelated historical snapshots.

Make feature refresh explicitly configurable.

Support:

- Explicit scoring date.
- Approved latest-available-snapshot mode.

Fail clearly if the requested snapshot is unavailable.

Do not silently fall back to another snapshot.

If existing feature engineering does not support a
single-snapshot refresh, identify the limitation and
implement the minimal safe adaptation where appropriate.


8. FUTURE SILVER SOURCE INTEGRATION
===================================

Prepare configuration support for:

SOURCE_LAYER = "SILVER"

Maintain separate Bronze and Silver source mappings.

Actual Silver table mappings will be confirmed after
access is granted.

Do not guess Silver table names or schemas.

Sai will provide the approved encryption/decryption
utility for Silver source data.

The inflowDescription column is expected to contain
encrypted values in Silver.

Inspect existing feature engineering source code to
identify where inflowDescription is consumed.

Identify any other confirmed encrypted source columns.

Implement a reusable integration point in:

01_ml_mscs_mrt_batch_security_utils.py

Requirements:

- Bronze processing must work without the pending
  Silver decryption utility.
- Apply decryption only to confirmed encrypted columns.
- Decrypt before dependent feature engineering.
- Do not implement custom encryption algorithms.
- Do not hardcode keys or secrets.
- Do not log encrypted or decrypted sensitive values.
- Do not unnecessarily persist decrypted descriptions.
- Use the approved platform secret-management mechanism
  when the real utility is integrated.
- Fail explicitly if Silver processing requires
  decryption and the approved utility is unavailable.
- Do not replace encrypted data with dummy values.
- Do not treat ciphertext as valid plaintext.

Initial status:

SILVER_DECRYPTION_STATUS = "PENDING_APPROVED_UTILITY"

Silver processing must fail safely until the required
source mappings and approved utility are available.


9. BATCH SCORING MODULE
=======================

Implement:

02_ml_mscs_mrt_batch_scoring.py

Responsibilities:

1. Resolve configured batch input.
2. Read requested scoring snapshot.
3. Load saved MLflow model.
4. Load saved feature and scoring contracts.
5. Validate all required raw model features.
6. Validate feature datatype compatibility.
7. Validate account and snapshot keys.
8. Verify scoring population uniqueness.
9. Apply the persisted Spark ML pipeline.
10. Extract the positive-class model score.
11. Apply configured classification threshold.
12. Prepare intermediate scoring results.
13. Return a Spark DataFrame.
14. Generate scoring summary metrics.

Internal scoring grain:

account_id + as_of_date

Use all 82 approved raw model features.

Do not add or remove model features.

Do not require:

- target_churn_3m
- Ground truth
- Training dataset
- Training split assignments
- Class weights
- Optuna
- Model training
- Model fitting
- Threshold tuning

Use Spark DataFrame transformations.

Do not convert full-volume scoring data to Pandas.

Do not collect full account-level records to the driver.

Do not perform individual account scoring using
Python loops.

Do not silently remove invalid input records.

Distinguish between:

- Missing required feature columns.
- Null values within existing feature columns.

Use persisted model preprocessing for approved missing
value handling.

Generate intermediate classification using:

predicted_churn = 1 when churn_score >= 0.64
predicted_churn = 0 when churn_score < 0.64

Do not use the classifier's default prediction label
unless it matches the configured threshold.

Intermediate predicted_churn is useful for run
summaries and approved output derivations.

Do not persist predicted_churn as an additional output
column because it does not exist in the approved
Power BI output contract.


10. EXISTING POWER BI OUTPUT CONTRACT
=====================================

An existing output table was previously created for
Power BI sample integration.

Existing reference output table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output

This table is the authoritative schema reference for
the new DEV batch output table.

We must reuse its exact output structure.

Do not create an alternative technical output schema.

Do not write to the reference table.

Do not modify its schema.

Do not delete, overwrite or truncate it.

Do not copy its sample data into the new output table.

Use it as a schema reference only.

Inspect existing local Python code to identify the
previous Power BI sample output generation logic.

Reuse existing approved transformations and field
mappings where available.

Since the reference table exists only in Databricks,
retrieve its actual Spark schema during Databricks
execution.

Do not claim that its exact runtime schema has been
validated from the local VS Code workspace.


11. EXACT OUTPUT TABLE STRUCTURE
================================

The reference Power BI table contains the following
15 columns, in the following expected order:

1. accountID
   Data type: INT

2. monthkey
   Data type: INT

3. fundID
   Data type: INT

4. membernumber
   Data type: INT

5. fundjoindate
   Data type: DATE

6. model_version
   Data type: STRING

7. ML Scoring Date
   Data type: DATE

8. churn_probability
   Data type: DECIMAL

9. risk_band
   Data type: STRING

10. primary_churn_driver
    Data type: STRING

11. additional_churn_drivers
    Data type: STRING

12. retention_category
    Data type: STRING

13. current_account_fum_amount
    Data type: DECIMAL

14. audit_load_timestamp
    Data type: TIMESTAMP

15. audit_run_id
    Data type: STRING

Retrieve the exact decimal precision and scale from the
existing reference table schema at runtime.

Do not guess DECIMAL precision or scale.

Validate exact:

- Column names
- Column casing
- Column spaces
- Column order
- Datatypes
- Decimal precision
- Decimal scale
- Nullability where enforced

Preserve "ML Scoring Date" exactly, including spaces
and capitalization.

Use appropriate escaping when referencing columns with
spaces in Spark SQL or Delta MERGE expressions.

Do not automatically normalize or rename existing
Power BI column names.

Do not add technical columns such as:

- prediction_horizon_months
- predicted_churn
- churn_score
- churn_threshold
- model_run_id
- model_status
- score_is_calibrated
- scored_at
- as_of_date

These may exist in intermediate DataFrames or execution
logs where necessary but must not be added to the final
output table.

If the actual reference table schema differs from the
expected screenshot-based contract, report the difference
and stop before writing until the discrepancy is resolved.


12. OUTPUT COLUMN MAPPING
==========================

Inspect and reuse the existing Power BI output generation
logic and approved source field mappings.

Map the 15 output columns using actual scoring results
and approved account metadata.


accountID:

Map from the existing internal account identifier using
the previously approved mapping.

Validate that conversion to INT is safe and does not
cause overflow, truncation or account collisions.


monthkey:

Reuse the existing approved monthkey derivation.

Do not assume its format is YYYYMM or another format
without inspecting the existing implementation.

It must correspond to the appropriate scoring snapshot
month according to the existing Power BI contract.


fundID:

Use the approved existing fund identifier mapping.


membernumber:

Use the approved existing member number mapping.


fundjoindate:

Use the existing approved fund join date mapping.

Do not modify the underlying account eligibility rules.


model_version:

Reuse the existing approved model version convention.

Configure an identifiable DEV candidate version linked
to the actual MLflow run.

Do not reuse an unrelated model version from the old
Power BI sample.

Do not invent a Unity Catalog registered model version.

If no version convention exists, propose a clear
run-linked identifier for confirmation.


ML Scoring Date:

Reuse the existing approved date semantics.

Determine whether this field represents the snapshot
date or actual scoring execution date from the existing
Power BI implementation.

Do not guess or silently change its meaning.

Keep audit execution time separate from the snapshot
semantics.


churn_probability:

Populate with the actual positive-class model score
from the saved XGBoost model.

Cast to the exact reference DECIMAL datatype.

The column name is preserved for Power BI compatibility.

The score is uncalibrated.

Document this limitation in execution metadata and
implementation documentation.

Do not claim that a score of 0.64 represents a
calibrated 64 percent probability of churn.


risk_band:

Reuse existing approved Power BI risk band boundaries
and classifications.

Verify that the existing mapping is appropriate for
the selected model score and threshold.

Do not invent new risk band thresholds.


primary_churn_driver:

Reuse the existing approved churn driver derivation
where it is valid for this model and feature contract.

Do not fabricate account-level churn explanations.


additional_churn_drivers:

Reuse approved additional churn driver logic.

Do not fabricate explanations or copy sample values.


retention_category:

Reuse existing approved retention category rules.

Do not invent new business classifications.


current_account_fum_amount:

Reuse the existing approved account-level FUM mapping.

Use FUM consistent with the scoring snapshot date.

Do not use future balances for historical scoring.

Cast to the exact reference DECIMAL datatype.


audit_load_timestamp:

Populate using consistent batch execution/load timestamp
semantics aligned with the existing audit contract.


audit_run_id:

Populate using the approved audit identifier convention.

If it represents a batch execution ID, generate one
unique batch run ID and reuse it for all records in
that execution.

Retain the actual MLflow model run ID separately in
execution logs or approved model-version metadata.

Do not confuse the batch execution ID with the model
training run ID.

IMPORTANT:

The reference table provides the schema, not the actual
business derivation rules.

Do not copy existing Power BI sample records, dummy
values, placeholder drivers or hardcoded business
classifications into batch results.

If approved field mapping or derivation logic is
unavailable:

- Identify the unresolved field.
- Report its dependency.
- Do not fabricate a value.
- Permit null only if the existing contract and approved
  DEV testing requirements explicitly allow it.
- Otherwise, block full output persistence.

Support read-only diagnostic scoring even when an
unresolved business output field prevents persistence.


13. METADATA ENRICHMENT
=======================

The model input dataset may not contain every required
Power BI output metadata column.

Inspect existing feature table metadata and source
mapping logic.

Reuse the existing prepared feature dataset where
required account metadata is available.

If additional source joins are needed, use the approved
Bronze source mappings.

Metadata enrichment must preserve the scoring grain.

Validate that metadata joins:

- Do not duplicate scoring records.
- Do not silently drop scoring records.
- Do not introduce future information.
- Use approved account identifiers.
- Respect the scoring snapshot date.

Reconcile populations before and after enrichment.

Do not join arbitrary current account metadata to
historical scoring records without validating its
point-in-time correctness.


14. CURRENT DEV OUTPUT TABLE
=============================

The new DEV batch scoring destination is:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput

Current destination configuration:

OUTPUT_DESTINATION = "DEV_MLOPS"

OUTPUT_CATALOG = "mer_wealth_dev"

OUTPUT_SCHEMA = "mer_wealth_mra_mlops"

OUTPUT_TABLE = "mlchurnoutput"

The new table must have the same exact output schema as:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output

Create a managed Delta table using the reference
schema without copying any reference records.

Use a supported schema-only creation approach.

Do not create the table during local development.

Create it only during explicitly enabled Databricks
execution when the table genuinely does not exist.

Do not modify the reference Power BI table.

Do not modify Bronze source tables.

Do not write to the normalized environment at present.


15. FUTURE NORMALIZED DESTINATION
==================================

Prepare configuration support for:

OUTPUT_DESTINATION = "NORMALIZED"

Future destination:

mer_wealth_dev.mer_wealth_normalized.mscs_mrt_fact_churnmodeloutput

Normalized schema access is pending.

Do not create or modify this destination now.

Once access is granted, validate its actual schema,
datatypes, field mappings, required constraints and
permissions against the approved output contract.

Do not assume that the final normalized schema is
identical without runtime verification.

Do not automatically alter the normalized table.

Allow destination-specific mapping only if an approved
difference is identified.

The intended migration should require minimal changes,
preferably configuration changes after the target
contract is confirmed.


16. OUTPUT PERSISTENCE MODULE
==============================

Implement:

03_ml_mscs_mrt_batch_output.py

Responsibilities:

- Resolve configured destination.
- Load the authoritative reference output schema.
- Validate all expected output fields.
- Prepare exact output column mapping.
- Cast to reference datatypes.
- Preserve reference column order.
- Validate destination existence.
- Validate destination schema.
- Create table if missing and writes are enabled.
- Perform Delta MERGE.
- Validate persisted output.
- Produce persistence summary.

Proposed output table grain:

accountID + monthkey

Use these columns as the proposed Delta MERGE key.

Validate that the internal account_id + as_of_date
scoring grain maps uniquely to accountID + monthkey.

Inspect the existing Power BI output logic and verify
whether accountID is unique across funds.

If fundID or another field is necessary to uniquely
identify an account, report the conflict and obtain
confirmation before changing the approved MERGE key.

Do not silently choose another key.

The table contains only 3-month churn predictions.

Do not include prediction_horizon_months in the final
output schema or MERGE key.


17. EXISTING TABLE AND RERUN HANDLING
=====================================

The workflow must support both first-time execution
and subsequent executions.

SCENARIO A: OUTPUT TABLE DOES NOT EXIST

- Create the managed Delta table from the reference
  output schema only if writes are explicitly enabled.
- Do not copy sample records.
- Persist validated scoring results.

SCENARIO B: OUTPUT TABLE ALREADY EXISTS

- Validate that the destination is a Delta table.
- Validate its schema against the reference schema.
- Validate existing key uniqueness.
- Fail if duplicate MERGE keys already exist.
- Do not drop, recreate or truncate the table.
- Perform safe Delta MERGE.

SCENARIO C: RERUN SAME SCORING MONTH

- Update matching accountID + monthkey records.
- Insert newly available valid scoring keys.
- Do not create duplicate records.
- Preserve records belonging to other months.

SCENARIO D: SCORE DIFFERENT MONTH

- Insert or update the requested scoring month.
- Preserve previously scored months.

SCENARIO E: INCOMPATIBLE DESTINATION SCHEMA

- Stop before writing.
- Report the exact schema mismatch.
- Do not automatically modify the existing schema.
- Do not enable uncontrolled schema evolution.

SCENARIO F: STALE RECORDS FOR THE SAME MONTH

- Detect existing records in the relevant month that
  are absent from the new scoring population.
- Report the mismatch explicitly.
- Do not silently ignore inconsistent populations.
- Do not automatically delete historical records.
- Require an approved reconciliation strategy before
  treating the affected snapshot as complete.

Distinguish between table not found and permission denied.

Do not treat permission errors as permission to create
a replacement table.

Default:

WRITE_ENABLED = False

When WRITE_ENABLED is False:

- No table creation.
- No table modification.
- No output persistence.

When WRITE_ENABLED is True:

- Create an approved missing DEV destination.
- Persist validated results.
- Validate affected snapshot records.

Never overwrite the entire output table.


18. BATCH VALIDATION MODULE
============================

Implement:

04_ml_mscs_mrt_batch_validation.py

Provide pre-scoring, post-scoring, output mapping and
post-persistence validation.


PRE-SCORING VALIDATION

- Configuration validity.
- Requested snapshot availability.
- Source availability.
- Model artifact availability.
- Model prediction horizon equals 3 months.
- Feature contract availability.
- Required 82 raw features.
- Feature datatype compatibility.
- Valid internal scoring keys.
- Duplicate account/date keys.
- Input population count.


POST-SCORING VALIDATION

- Input/output population reconciliation.
- Duplicate internal scoring keys.
- Null scores.
- NaN scores.
- Infinite scores.
- Invalid scores outside the valid range.
- Predicted churn count.
- Predicted non-churn count.
- Predicted churn percentage.
- Minimum model score.
- Maximum model score.
- Mean model score.
- Configured threshold.
- Model run ID.
- Model status.


OUTPUT MAPPING VALIDATION

- Exact 15 reference output columns.
- Exact column order.
- Exact column names and casing.
- Datatype compatibility.
- Decimal precision and scale.
- Valid accountID.
- Valid monthkey.
- Safe numeric casting.
- Approved metadata mappings.
- Approved risk band derivation.
- Positive-class score reconciliation before casting.
- Account-level FUM mapping.
- No unexpected population loss.
- No duplicate accountID + monthkey keys.
- Valid audit metadata.
- Unresolved mandatory fields.


POST-PERSISTENCE VALIDATION

- Destination table exists.
- Destination schema matches reference.
- Scoring month is present.
- Persisted scoring population is correct.
- No duplicate MERGE keys.
- Valid churn_probability values.
- Valid model_version values.
- Valid audit_load_timestamp.
- Valid audit_run_id.
- No unauthorized additional columns.
- Preservation of unrelated scoring months.

Batch inference is label-free.

Do not calculate precision, recall, confusion matrix,
F1 or F2 without a separate approved labeled
evaluation dataset.

Do not access the reserved QA dataset.


19. BATCH EXECUTION ENTRY POINT
===============================

Implement:

05_ml_mscs_mrt_batch_execution.py

This is the primary end-to-end execution entry point.

It must orchestrate:

1. Load central configuration.
2. Initialize runtime dependencies.
3. Validate configuration.
4. Resolve source layer.
5. Resolve scoring snapshot.
6. Optionally refresh features.
7. Validate input population.
8. Load saved MLflow model.
9. Load feature contract.
10. Perform batch scoring.
11. Validate scoring results.
12. Enrich approved output metadata.
13. Map existing Power BI output fields.
14. Load authoritative output schema.
15. Validate exact output structure.
16. Conditionally persist output.
17. Validate persisted results.
18. Produce execution summary.

The execution script must initialize all required
dependencies independently.

Do not rely on earlier Databricks interactive executions.

Include clear error handling.

Fail fast on critical validation errors.

Do not silently ignore failures.

Use Spark-efficient processing.

Avoid unnecessary repeated full-volume actions.

Manage cached Spark DataFrames and release resources
appropriately after execution.


20. EXECUTION MODES
===================

Support the following modes.


MODE 1: SMOKE_TEST

- Score a small sample of the requested snapshot.
- Load the actual saved MLflow model.
- Validate required features.
- Validate pipeline compatibility.
- Validate output mappings wherever possible.
- No output table creation.
- No output writes.


MODE 2: FULL_DRY_RUN

- Score the full requested snapshot.
- Generate the complete mapped output.
- Validate scoring population.
- Validate exact output schema.
- Report unresolved dependencies.
- No output table creation.
- No output writes.


MODE 3: FULL_WRITE

- Score the full requested snapshot.
- Generate the exact Power BI-compatible output.
- Validate all mandatory mappings.
- Create output table if required.
- Perform Delta MERGE.
- Perform persisted-output validation.

Requires explicit write enablement.


MODE 4: RERUN_VALIDATION

- Rerun the same scoring snapshot.
- Verify idempotent output persistence.
- Ensure no duplicate output keys.
- Verify other scoring months are preserved.
- Detect any stale unmatched records.

Do not write partial smoke-test results into the
normal full-volume destination.


21. DATABRICKS JOB PREPARATION
==============================

Prepare the batch execution scripts for independent
Databricks job execution.

Suggested DEV job name:

job_mscs_mrt_batch_scoring_3m_dev

Initially support manual Run Now execution.

Do not enable a recurring schedule.

Support configurable job parameters:

- Environment
- Scoring date
- Source layer
- Batch input mode
- Feature refresh enabled
- Output destination
- Execution mode
- Write enabled
- Optional feature table Delta version

Inspect the repository for existing approved Databricks
job and deployment patterns.

Follow existing conventions if available.

Otherwise, provide manual Databricks job setup
instructions using the Python batch execution entry point.

Do not create new subfolders for job configurations.

Do not generate notebook files.

Do not introduce YAML or JSON job files unless required
by an existing approved project convention.

Do not automatically create, deploy, execute or schedule
a Databricks job from VS Code.

Proposed logical job stages:

- Configuration and source prechecks.
- Optional feature refresh.
- Model loading and batch scoring.
- Output mapping and validation.
- Output persistence.
- Final validation.

Scoring and persistence may execute within the same
Python job task to avoid transferring in-memory Spark
DataFrames between different task sessions.

Do not pass Spark DataFrames through Databricks
task values.

Use a durable approved handoff if separate tasks are
required.


22. LOGGING AND EXECUTION SUMMARY
==================================

Provide clear structured logging.

Include:

- Batch execution ID.
- Execution start and end times.
- Execution mode.
- Environment.
- Source layer.
- Input mode.
- Feature refresh status.
- Input feature table.
- Scoring snapshot date.
- Optional input Delta version.
- Reference output table.
- Model name.
- Model URI.
- MLflow model run ID.
- Model version identifier.
- Model status.
- Prediction horizon.
- Classification threshold.
- Model score calibration status.
- Required model feature count.
- Input population count.
- Scored population count.
- Predicted churn count.
- Predicted non-churn count.
- Invalid score count.
- Output mapping status.
- Unresolved output field mappings.
- Output destination.
- Output table already exists or newly created.
- Write-enabled status.
- Persistence status.
- Affected snapshot or month.
- Inserted/updated counts where supported.
- Duplicate key count.
- Validation status.
- Stage-level execution duration.
- Total execution runtime.

Do not expose:

- Encryption keys.
- Credentials.
- Secrets.
- Decrypted descriptions.
- Unnecessary account-level sensitive information.

Do not fabricate unavailable execution metrics.

Do not report successful validation before that
validation has actually passed.


23. STRICT RESTRICTIONS
========================

Do not:

- Create new subfolders.
- Create a separate batch directory.
- Create a separate configuration file.
- Generate .ipynb notebook files.
- Rename existing Python files.
- Modify the existing Power BI sample output table.
- Copy Power BI sample records into the new table.
- Design an alternative output schema.
- Add prediction_horizon_months to the output table.
- Add predicted_churn to the output table.
- Add unapproved technical output columns.
- Invent business field mappings.
- Fabricate churn drivers.
- Invent risk band rules.
- Retrain any model.
- Retune model hyperparameters.
- Retune the model threshold.
- Register another model.
- Change the 82-feature model contract.
- Change approved eligibility rules.
- Change target churn definitions.
- Modify ground truth.
- Modify temporal split assignments.
- Access the reserved QA dataset.
- Modify Bronze source tables.
- Write to normalized tables now.
- Invent Silver source mappings.
- Implement custom encryption algorithms.
- Drop or truncate an existing output table.
- Automatically deploy or schedule jobs.
- Promote the model to production.
- Convert full-volume scoring data to Pandas.
- Install additional dependencies without approval.

Keep existing feature engineering and training scripts
backward compatible.


24. EXPECTED FILE RESPONSIBILITIES
===================================

Existing file to extend:

ml_mscs_mrt_config.py

Purpose:
Central configuration and environment switches.


New batch files:

01_ml_mscs_mrt_batch_security_utils.py

Purpose:
Future approved Silver decryption integration.


02_ml_mscs_mrt_batch_scoring.py

Purpose:
Model loading, feature contract validation and
Spark batch inference.


03_ml_mscs_mrt_batch_output.py

Purpose:
Power BI-compatible output mapping, reference schema
handling, Delta table creation and safe persistence.


04_ml_mscs_mrt_batch_validation.py

Purpose:
Reusable input, scoring, output schema and
persisted-output validation.


05_ml_mscs_mrt_batch_execution.py

Purpose:
Independent batch execution and Databricks job
orchestration entry point.

All new files must remain in the same existing
MRT directory.

Use the separate batch sequence starting from 01.


25. IMPLEMENTATION DELIVERABLES
================================

Implement the actual Python source code changes in the
local VS Code workspace.

Do not provide only a design or conceptual explanation.

After implementation, provide a summary containing:

1. Existing Python files inspected.
2. Existing Python files modified.
3. New Python files created.
4. Purpose of each new file.
5. Confirmation that no new subfolders were created.
6. Confirmation of separate batch sequencing from 01.
7. Central configuration changes.
8. Existing Bronze source mappings reused.
9. Future Silver integration placeholders.
10. Model-loading implementation.
11. Feature contract validation.
12. Existing Power BI output logic identified.
13. Exact output column mapping for all 15 fields.
14. Any unresolved output column mappings.
15. Reference schema retrieval approach.
16. Schema-only DEV table creation implementation.
17. Handling when the output table already exists.
18. Delta MERGE key and uniqueness checks.
19. Idempotent persistence and rerun strategy.
20. Numeric-prefix Python import compatibility.
21. Exact Databricks execution entry point.
22. Input parameters required.
23. Read-only smoke test instructions.
24. Full-volume dry-run instructions.
25. DEV output table creation/write instructions.
26. Rerun and duplicate prevention test instructions.
27. Manual Databricks job creation instructions.
28. Required future Silver source changes.
29. Required future normalized destination changes.
30. Pending dependencies and limitations.

Perform static syntax validation where possible.

Validate local import and configuration references.

Do not claim that Databricks runtime validation has
passed unless actually executed in Databricks.

Do not claim unresolved field mappings have been
implemented successfully.

Highlight missing dependencies instead of inventing
values.

Proceed with the actual Python implementation now.
