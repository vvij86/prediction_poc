MRA – CatBoost Multi-Horizon Model Training Integration

We need to extend the existing Member Retention Analytics (MRA) multi-horizon machine learning framework to support CatBoost as an additional candidate classification algorithm.

Read and strictly follow all applicable instructions in ".github/copilot-instructions.md".

Proceed with implementation in Agent Mode.

1. Review existing implementation

Review the existing implementation, particularly:

- "ml_mscs_mrt_multi_horizon_tree_models.py"
- "ml_mscs_mrt_config.py"
- Existing multi-horizon baseline model training modules
- "ml_mscs_mrt_temporal_split_execution" notebook
- Existing preprocessing and feature-selection utilities
- Existing model evaluation utilities
- Existing MLflow logging and inference verification utilities
- Existing model configuration classes

Identify the actual relevant files, functions and interfaces from the repository rather than assuming their structure.

The existing framework supports Logistic Regression, Random Forest and XGBoost for:

- 1-month churn prediction
- 2-month churn prediction
- 3-month churn prediction
- Unweighted class configuration
- Balanced class configuration

All six full-volume Random Forest training runs have completed successfully.

XGBoost smoke tests have completed successfully, but full-volume XGBoost training encountered Spark executor termination. A platform infrastructure capacity upgrade request is currently pending.

Preserve all existing successful implementations and ensure backward compatibility.

Do not make unrelated refactoring changes.

2. Current Databricks runtime and cluster configuration

The existing DEV ML cluster configuration is:

- Databricks Runtime: 18 LTS ML CPU
- Python: 3.12.3
- Apache Spark: 4.1.0
- PySpark: 4.1.0
- Scala: 2.13
- MLflow: 3.8.1
- XGBoost: 3.1.1
- Driver type: m5d.large
- Driver memory: 8 GB
- Driver vCPUs: 2
- Worker type: r5.xlarge
- Worker memory: 32 GB
- Worker vCPUs: 4
- Worker count: 1
- Spark default parallelism: 4

A separate infrastructure upgrade has been approved and requested, but completion is pending.

Do not assume the upgraded cluster is available.

Detect the actual runtime and cluster configuration dynamically wherever practical.

3. CatBoost compatibility testing already completed

CatBoost 1.2.10 has been successfully installed at the notebook level in a separate temporary Databricks notebook using:

%pip install catboost==1.2.10

The following runtime verification has completed successfully:

- CatBoost import
- Python 3.12 compatibility
- CPU-based model training
- Numerical feature handling
- Native categorical feature handling
- Balanced class weighting
- Probability prediction
- Evaluation metric calculation
- Model serialization
- Model reload
- Prediction consistency after reload

Synthetic smoke test results:

- Total records: 10,000
- Training records: 8,000
- Validation records: 2,000
- ROC-AUC: 0.8253
- Average precision: 0.5941
- Accuracy: 0.968
- Precision: 0.5479
- Recall: 0.5634
- F1-score: 0.5556
- Training time: 2.95 seconds
- Scoring time: 0.05 seconds
- Reload maximum absolute probability difference: 0.0
- Total notebook cell execution time: approximately 8 seconds

These results validate basic CatBoost functionality on the existing driver only.

Do not treat synthetic performance metrics as actual MRA model performance metrics.

Do not treat the synthetic smoke test as evidence of full-volume or distributed training capacity.

There is no need to repeat the synthetic test unless required to diagnose a new compatibility issue.

4. Platform dependency request must not block implementation

The CatBoost Spark library is not currently installed.

A separate platform request will be raised for persistent installation of:

PyPI package:

catboost==1.2.10

Proposed Maven package:

ai.catboost:catboost-spark_4.1_2.13:1.2.10

The platform request will also include dependency compatibility validation involving:

- databricks-sdk==0.67.0
- pydantic==2.10.6
- protobuf==5.29.4
- dbt-databricks, if installed
- MLflow
- XGBoost
- PySpark

Do not wait for the platform request to be raised, approved or completed before implementing CatBoost.

Complete the implementation of both local Python and distributed Spark CatBoost backends now.

Execution must depend on actual runtime availability and resource compatibility, not platform ticket status.

Do not automatically install cluster-wide libraries, modify cluster policies, upgrade dependencies or restart shared compute.

5. Architectural requirements

Extend the existing multi-horizon training framework to support:

algorithm="catboost"

Introduce explicit support for:

- Local Python CatBoost backend
- Distributed Spark CatBoost backend

Use existing configuration and training interfaces wherever appropriate.

If additional configuration fields are required, introduce them with backward-compatible defaults.

Keep CatBoost-specific logic modular and isolated from existing Logistic Regression, Random Forest and XGBoost implementations.

Use lazy or conditional imports so that missing optional CatBoost dependencies do not prevent existing models from running.

Do not silently switch between local and distributed backends.

The requested backend must be explicitly recorded in training logs, results and MLflow metadata.

Inspect and verify the appropriate CatBoost Spark APIs for the targeted Spark and Scala versions. Clearly identify any distributed API compatibility checks that require execution on the Databricks cluster.

Do not claim that distributed training has been verified before it has actually been executed successfully.

6. Supported execution modes

Implement three distinct execution modes:

A. Smoke testing

- Use actual MRA training and validation datasets.
- Follow the existing deterministic smoke sampling implementation.
- Begin with 1,000 records per class.
- Support unweighted and balanced configurations.
- Validate complete training, scoring, evaluation, logging and reload functionality.

B. Sample-based actual-data training

Support configurable bounded sample sizes using the actual MRA historical datasets.

Initial candidate training sample sizes:

- 10,000 records
- 50,000 records
- 100,000 records

These values are candidate benchmark sizes and not guaranteed safe memory limits.

Use representative class distributions for model evaluation.

Ensure both positive and negative target classes are available.

Keep training and validation sample limits independently configurable.

Record the sampling method, seed, source population counts and actual sampled counts.

Do not label sample-based training as full-volume training.

C. Full-volume distributed training

Support full historical dataset training through the distributed CatBoost Spark backend.

Enable execution only when:

- Required distributed CatBoost libraries are available.
- Runtime compatibility checks pass.
- Spark executor configuration is compatible.
- Required training resources are available.

Do not require confirmation of platform ticket completion if the runtime prerequisites are already satisfied.

Do not silently fall back to local Python CatBoost when distributed training is unavailable.

Provide an actionable error message identifying missing prerequisites.

7. Critical memory and resource safeguards

The current historical training dataset contains approximately 8.3 million training account-snapshot records and 1.75 million validation account-snapshot records for the observed one-month model run.

The combined volume is approximately 10.05 million records.

The existing driver has only 8 GB of physical RAM.

Strictly prohibit collecting the complete historical training or validation dataset into driver-side Python memory.

For local CatBoost:

- Perform sampling within Spark before collecting records.
- Enforce explicit maximum training and validation row limits.
- Select only required feature and target columns.
- Apply deterministic sampling.
- Verify bounded row counts before materialization.
- Estimate memory requirements conservatively where practical.
- Account for Pandas conversion and CatBoost training memory overhead.
- Limit local CatBoost training to 2 CPU threads on the existing driver.
- Fail safely when the requested sample exceeds configured limits.

Do not use unrestricted "toPandas()", "collect()" or equivalent driver-side materialization.

A full-volume training request must never accidentally execute through the local Python backend.

Release temporary Python objects and unpersist Spark DataFrames owned by the CatBoost workflow after successful execution or failure.

Do not clear unrelated Spark caches or shared intermediate datasets.

Do not terminate or restart shared compute automatically.

Run candidate models sequentially rather than concurrently.

8. Preserve existing datasets and temporal split strategy

Reuse the existing:

- Historical feature dataset
- Ground truth dataset
- Temporal split dataset
- Training snapshots
- Validation snapshots
- Target label configuration
- Horizon-specific outcome eligibility rules
- Feature-selection rules
- Leakage prevention rules

Support the existing prediction horizons:

- 1 month
- 2 months
- 3 months

Do not modify:

- Business churn definitions
- Historical account eligibility
- Target label logic
- Outcome date windows
- Historical snapshot dates
- Temporal separation gaps
- Existing feature-engineering business rules
- Existing persistent database table structures

Do not introduce AccountSummary.reportingDate-based historical as-of-date filtering or historical source row ordering.

Continue following the existing historical eligibility and point-in-time feature rules.

Use only TRAIN data for model fitting and VALIDATION data for preliminary model evaluation.

Do not use internal development holdout data or reserved QA snapshots for training, threshold optimization or model selection.

Do not regenerate historical datasets or ground truth datasets.

9. Feature selection and CatBoost preprocessing

Reuse existing feature-selection configurations and exclusion rules wherever possible.

Preserve the exclusion of:

- Account and member identifiers
- Target labels from the feature vector
- Outcome-related dates
- Leakage-prone attributes
- Unsupported feature columns
- Other deliberately excluded attributes

Retain existing handling of web engagement features that are completely null in training data.

Record the exact selected feature list for each prediction horizon.

CatBoost supports native categorical features.

Inspect the actual feature dataset schema and identify legitimate categorical columns, potentially including:

- Benefit class
- Benefit type
- Database code
- Member source

Do not treat every string column as a valid categorical feature.

Do not use identifiers as categorical predictors.

Ensure appropriate:

- Categorical missing-value handling
- Numerical missing-value handling
- Consistent feature data types
- Deterministic feature ordering
- Training and inference schema consistency

Avoid unnecessary one-hot encoding for native CatBoost categorical features.

Reuse existing preprocessing logic where compatible, but do not force a preprocessing design that unnecessarily removes CatBoost's native categorical-feature capability.

Fit any data-dependent preprocessing exclusively on training data.

Apply identical schema and preprocessing logic during validation, persisted-model reload and subsequent scoring.

Document any necessary feature preprocessing differences between CatBoost and other candidate algorithms.

10. Class imbalance and class weighting

Support the existing class weighting configuration:

class_weighting="unweighted"

and:

class_weighting="balanced"

Review how the current training framework calculates class weights for Logistic Regression, Random Forest and XGBoost.

The MRA churn dataset is highly imbalanced.

Ensure the CatBoost implementation correctly handles the positive and negative class distribution.

Pay particular attention to the existing smoke-test implementation, which samples equal numbers of positive and negative records.

Do not accidentally compensate for class imbalance twice by applying natural-population balanced class weights to an already balanced sampled dataset without explicitly documenting the experimental design.

Preserve existing experimental configurations for comparable smoke testing, but distinguish them from statistically representative model evaluation.

If multiple weighting strategies are required, expose them explicitly and record their meaning.

Use only one CatBoost class-weighting mechanism at a time.

Do not simultaneously apply manually calculated class weights, automatic class weights and scale_pos_weight.

Record:

- Natural training class counts
- Actual sampled training class counts
- Natural validation class counts
- Actual validation sample class counts
- Churn prevalence
- Effective negative class weight
- Effective positive class weight
- Class-weight calculation method
- Sampling method

Do not perform SMOTE or synthetic oversampling of actual MRA records.

Keep alternative class weighting configurations available for future optimization.

11. Preliminary CatBoost hyperparameters

Use configurable preliminary defaults for the local backend:

iterations=100
depth=6
learning_rate=0.1
loss_function="Logloss"
eval_metric="AUC"
task_type="CPU"
thread_count=2
random_seed=42
verbose=False
allow_writing_files=False

Map equivalent parameters to the distributed CatBoost Spark API using verified parameter names and supported capabilities.

Do not assume Python CatBoost constructor arguments are identical to Spark CatBoost configuration parameters.

Use a default classification threshold of:

classification_threshold=0.5

Keep all relevant parameters configurable for later fine-tuning.

Do not perform extensive hyperparameter tuning in this implementation phase.

These are baseline training settings, not final optimized parameters.

12. Model evaluation metrics

Reuse existing evaluation utilities wherever appropriate.

Capture the following metrics consistently:

- ROC-AUC
- PR-AUC
- Average precision, if calculated separately
- Accuracy
- Precision
- Recall
- F1-score
- True positives
- True negatives
- False positives
- False negatives
- False-positive rate
- False-negative rate
- Training class distribution
- Validation class distribution

Use positive-class probabilities for ranking-based metrics.

Ensure the positive-class probability is mapped to the correct churn target class.

Do not incorrectly treat accuracy as the primary model selection metric for the imbalanced churn dataset.

Do not incorrectly treat average precision and trapezoidal PR-AUC as identical metrics.

If Spark and local Python evaluation methods use different numerical definitions, document and label those differences.

Keep metric definitions consistent across algorithms wherever possible.

For meaningful model comparison, use identical eligible validation populations or clearly documented comparable deterministic samples.

Where appropriate, support future calculation of:

- Precision at top 1%, 5% and 10%
- Recall at top 1%, 5% and 10%
- Lift at top 1%, 5% and 10%
- Probability calibration metrics

Do not introduce unsupported claims about CatBoost outperforming other models.

13. Classification threshold optimization readiness

Preserve the existing configurable classification threshold.

Ensure predicted churn probabilities are available for subsequent threshold optimization.

Do not hard-code the final production classification threshold.

Ensure that future threshold evaluation can be performed using persisted models and validation probabilities without retraining.

Support recording both the model's probability output and the resulting threshold-based classification where appropriate.

Do not perform final threshold optimization or risk-band selection as part of the preliminary CatBoost implementation.

These activities will be performed during subsequent model evaluation.

14. MLflow integration

Integrate CatBoost into the existing MLflow experiment tracking framework.

Use the appropriate MLflow model flavor or a compatible model wrapper for the selected backend.

Verify compatibility with MLflow 3.8.1.

Log:

- Algorithm
- Prediction horizon
- Backend type
- Execution mode
- Class weighting configuration
- Effective class weights
- Smoke-test indicator
- Sample-based training indicator
- Full-volume training indicator
- Classification threshold
- Model hyperparameters
- Model input signature
- Selected feature names
- Categorical feature names
- Training and validation class counts
- Sampling parameters
- Training and validation dataset versions
- Ground truth and temporal split table versions
- Existing temporal split metadata
- Runtime and cluster configuration
- Python and Spark versions
- CatBoost version
- MLflow version
- Relevant dependency versions
- Evaluation metrics
- Execution timings
- Model serialization verification
- Inference consistency verification

Ensure persisted models contain or are accompanied by the preprocessing, feature schema, feature order and categorical-feature metadata required to score raw input records consistently.

Include relevant CatBoost dependencies in the model environment requirements.

Ensure the local backend and distributed backend are persisted and reloaded using appropriate compatible mechanisms.

If the distributed persisted model requires a Spark runtime and JVM library, explicitly record those deployment prerequisites rather than implying it can be scored in an ordinary Python environment.

Reload the logged model using the appropriate MLflow mechanism.

Compare predictions from the original fitted model and the reloaded model using identical validation input records.

Use a maximum absolute probability difference tolerance of 1e-6, or a justified backend-appropriate tolerance consistent with the existing model verification framework.

Do not register or promote preliminary models as production models.

Do not change existing registered model versions or aliases.

Preserve existing MLflow experiment naming and run naming conventions.

Ensure sampled and full-volume runs are clearly distinguishable.

15. Execution timing and resource benchmarking

Capture separate timings for:

- Spark dataset preparation
- Data sampling
- Bounded Spark-to-Python conversion, where applicable
- Feature preprocessing
- Model fitting
- Validation scoring
- Metric calculation
- MLflow model logging
- Model reload verification
- Total execution time

Log relevant timings in seconds.

Reuse the existing timing structure wherever compatible.

Capture resource information where reasonably available without introducing heavy monitoring overhead.

Record:

- Driver type
- Worker type
- Worker count
- CPU thread configuration
- Execution backend
- Actual training row count
- Actual validation row count
- Selected feature count

Clearly distinguish local sampled training timings from distributed full-volume training timings.

Do not make unsupported runtime estimates for production-sized datasets.

16. Runtime compatibility precheck

Extend the existing runtime precheck utility to support:

collect_tree_runtime_precheck(
    spark,
    algorithm="catboost"
)

Include:

- Python CatBoost availability
- Python CatBoost version
- CatBoost Spark availability
- Distributed JVM library availability where verifiable
- Python version
- Spark version
- Scala compatibility information
- Databricks runtime version
- MLflow version
- Cluster driver and worker configuration
- Default Spark parallelism
- Spark executor cores
- Spark task CPU configuration
- Executor memory
- Local backend availability
- Distributed backend availability
- Applicable dependency warnings
- Clear explanation of unavailable execution modes

For distributed CatBoost training, review the documented requirement for one training task per executor and the relationship between spark.task.cpus and spark.executor.cores.

Do not assume default Spark parallelism alone establishes compatibility.

Do not automatically change global Spark executor or task CPU configuration.

Assess the possible impact of any required configuration changes on existing shared-cluster workloads.

Fail fast with a clear prerequisite message if distributed training is requested on an incompatible runtime.

A missing distributed dependency must not prevent local CatBoost training or existing model algorithms from working.

17. Generate exact Databricks notebook execution cells

Provide separate executable cells based on the verified existing implementation.

Cell 1 – Optional notebook-level library installation

%pip install catboost==1.2.10

Explain that this installation is needed only when CatBoost is unavailable in the execution notebook.

The previous temporary notebook installation does not automatically make CatBoost available in other notebooks.

Cell 2 – Python restart

dbutils.library.restartPython()

Clearly explain that restarting Python clears existing notebook Python state.

Ensure all required framework imports and initialization cells are executed again after restart.

Do not restart the entire shared cluster.

Cell 3 – Framework imports and CatBoost runtime precheck

Provide the exact required imports.

Execute the CatBoost compatibility precheck and display the results.

Cell 4 – CatBoost 3M unweighted smoke training

Use the existing framework configuration equivalent to:

algorithm="catboost"
horizon_months=3
class_weighting="unweighted"
smoke_test=True
smoke_rows_per_class=1000

Use the appropriate local backend explicitly.

Store the result in a separately named variable.

Cell 5 – CatBoost 3M balanced smoke training

Use the equivalent configuration with balanced class weighting.

Run separately after successful unweighted smoke testing.

Cell 6 – CatBoost smoke result comparison

Display both smoke-test results, including:

- Performance metrics
- Class counts
- Effective weights
- Runtime information
- Backend type
- Execution timings
- MLflow run IDs
- Model reload verification

Cell 7 – CatBoost 3M sample-based unweighted training

Generate an executable cell using the actual MRA historical datasets with a bounded configurable training sample.

Use an initial candidate training sample of 10,000 records.

Apply independently bounded, representative validation sampling.

Clearly identify this as sample-based training.

Cell 8 – CatBoost 3M sample-based balanced training

Generate the corresponding balanced training configuration.

Cell 9 – Progressive sample-size benchmarking

Generate configurable sequential execution for candidate training sample sizes:

10000
50000
100000

Apply memory limits and explicit validation before each run.

Make it possible to execute each sample size independently.

Do not automatically run every sample size if an earlier run fails or resources are insufficient.

Cell 10 – Distributed CatBoost compatibility precheck

Validate the distributed Spark backend and required resource configuration.

Clearly report whether full-volume distributed training is available.

Cell 11 – CatBoost 3M full-volume unweighted distributed training

Generate the exact executable configuration for distributed training.

Enforce all runtime prerequisites before execution.

Cell 12 – CatBoost 3M full-volume balanced distributed training

Generate the equivalent distributed balanced training configuration.

Do not execute when distributed prerequisites are unavailable.

Cell 13 – Multi-horizon unweighted training

Generate a sequential execution loop for:

for horizon in (3, 2, 1):

Use an explicitly selected and validated backend and execution mode.

Preserve each successful result independently.

Cell 14 – Multi-horizon balanced training

Generate the equivalent sequential balanced training loop.

Do not run unweighted and balanced training concurrently.

Cell 15 – Consolidated CatBoost results

Display all relevant model results with:

- Algorithm
- Horizon
- Class weighting
- Execution mode
- Backend
- Training records
- Validation records
- Performance metrics
- Training time
- Scoring time
- Total execution time
- MLflow run ID
- Model URI
- Reload verification status

Ensure notebook execution cells do not assume undeclared configuration fields or nonexistent repository APIs.

Use the actual implemented configuration interfaces.

Do not automatically execute any model training from Copilot.

18. Failure handling and resumability

Provide clear and actionable exception messages for:

- Missing CatBoost dependency
- Missing CatBoost Spark dependency
- Unsupported runtime
- Incompatible executor configuration
- Unsafe local data materialization
- Invalid sample size
- Missing required features
- Invalid categorical data
- Missing target classes
- Model training failure
- Metric calculation failure
- MLflow logging failure
- Model reload verification failure

Ensure failed runs are accurately represented in MLflow.

Do not report failed or partially completed runs as successful.

Preserve previously completed results when a subsequent horizon fails.

Do not automatically rerun successful models unnecessarily.

Ensure temporary resources are released in failure paths.

19. Regression protection and development constraints

Preserve backward compatibility with existing:

- Logistic Regression training
- Random Forest training
- XGBoost training
- Existing model configuration classes
- Existing notebook execution cells
- Existing MLflow result structures
- Existing downstream inference expectations

Do not rename existing files, functions or configuration classes unless absolutely necessary.

Do not install dependencies on the local VS Code development machine.

Do not attempt to execute Databricks-dependent training locally.

Do not make changes to production data, model registrations, deployment configurations or shared database schemas.

Perform available syntax, static and import-structure checks without requiring unavailable Databricks or CatBoost Spark runtime components.

Verify the targeted APIs for:

- CatBoost 1.2.10
- Spark 4.1.0
- Python 3.12.3
- MLflow 3.8.1

Pay particular attention to model-fit APIs, feature metadata, probability predictions, model serialization, post-fit metadata access, model logging and reload behavior.

Clearly distinguish static verification from successful runtime execution.

Do not claim runtime tests were executed unless they were actually performed.

20. Expected deliverables

After implementation, provide:

1. Summary of the existing implementation inspected.
2. List of files created or modified.
3. Explanation of architectural changes.
4. Local and distributed CatBoost backend design.
5. Configuration fields and preliminary hyperparameters.
6. Feature selection and preprocessing design.
7. Class-weighting and sampling strategy.
8. Memory safeguards and backend validation.
9. MLflow logging and model reload implementation.
10. Regression safeguards for existing algorithms.
11. Exact executable Databricks notebook cells.
12. Expected model metrics and result structure.
13. Syntax and static validation results.
14. Any unresolved compatibility concerns.
15. Distributed training prerequisites.
16. Recommended sequential execution instructions.

Complete the implementation now without waiting for the platform request.

Provide all applicable notebook execution cells, including smoke testing, sample-based actual MRA training and full-volume distributed training.

We will independently execute the appropriate cells based on runtime readiness, available libraries and cluster capacity.

Do not automatically execute training, install cluster-wide libraries, modify shared compute configuration or restart the cluster.

Proceed with implementation in Agent Mode.
