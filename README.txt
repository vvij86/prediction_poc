# ============================================================
# CELL 36 - PINNED DATASET AND RF PIPELINE VERIFICATION
# Read-only / no retraining / no table modifications
# ============================================================

import mlflow
import mlflow.spark

from mlflow.tracking import MlflowClient

client = MlflowClient()

EXPERIMENT_ID = "1074067138973232"

print("=" * 70)
print("PINNED DATASET AND RF PIPELINE VERIFICATION")
print("=" * 70)

# ============================================================
# 1. Locate original Random Forest baseline
# ============================================================

runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        "attributes.status = 'FINISHED' "
        "AND tags.`mlflow.runName` = "
        "'mrt_preliminary_random_forest_3m_unweighted'"
    )

)

assert len(runs) == 1

baseline_run = runs[0]

params = baseline_run.data.params

print("Baseline run ID:", baseline_run.info.run_id)

# ============================================================
# 2. Inspect feature table version changes
# ============================================================

feature_table = params["feature_source_table"]

print("\n=== FEATURE TABLE VERSION HISTORY ===")

display(

    spark.sql(
        f"DESCRIBE HISTORY {feature_table}"
    )

    .filter("version >= 29")

    .select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics"
    )

    .orderBy("version", ascending=False)

)

# ============================================================
# 3. Verify accessibility of original pinned datasets
# ============================================================

dataset_specs = [

    (
        "Features",
        "feature_source_table",
        "feature_source_version",
        29
    ),

    (
        "Ground truth",
        "ground_truth_table",
        "ground_truth_table_version",
        3
    ),

    (
        "Temporal split",
        "temporal_split_table",
        "temporal_split_table_version",
        0
    )

]

pinned_datasets = {}

for name, table_key, version_key, version in dataset_specs:

    table_name = params[table_key]

    assert int(params[version_key]) == version

    df = (

        spark.read

        .format("delta")

        .option("versionAsOf", version)

        .table(table_name)

    )

    assert df.limit(1).count() == 1, (
        f"Dataset unavailable or empty: {name}"
    )

    pinned_datasets[name] = df

    print(
        name,
        "| Version:",
        version,
        "| PASSED"
    )

# ============================================================
# 4. Inspect saved Random Forest pipeline
# ============================================================

model_uri = (
    f"runs:/{baseline_run.info.run_id}/pipeline_model"
)

rf_baseline_model = mlflow.spark.load_model(
    model_uri
)

print("\n=== SAVED PIPELINE STAGES ===")

for i, stage in enumerate(
    rf_baseline_model.stages
):

    print(
        i,
        "|",
        type(stage).__name__
    )

rf_classifier = rf_baseline_model.stages[-1]

assert (
    type(rf_classifier).__name__
    == "RandomForestClassificationModel"
), "Expected Random Forest as the final stage"

print("\n=== RANDOM FOREST MODEL CONFIGURATION ===")

print("Features column:", rf_classifier.getFeaturesCol())

print("Label column:", rf_classifier.getLabelCol())

print("Probability column:", rf_classifier.getProbabilityCol())

print("Prediction column:", rf_classifier.getPredictionCol())

print("Number of features:", rf_classifier.numFeatures)

print("Number of trees:", rf_classifier.getNumTrees)

assert rf_classifier.numFeatures == 546

# ============================================================
# 5. Verify availability of required datasets and columns
# ============================================================

for name, df in pinned_datasets.items():

    assert "account_id" in df.columns

    assert "as_of_date" in df.columns

    print(
        name,
        "| Key verification: PASSED"
    )

assert (

    "target_churn_3m"
    in pinned_datasets["Ground truth"].columns

)

print("\nTemporal split columns:")

print(
    pinned_datasets["Temporal split"].columns
)

# ============================================================
# 6. Completion summary
# ============================================================

print("\n" + "=" * 70)

print("PINNED DATASET VERIFICATION PASSED")

print("=" * 70)

print("Feature version: 29")

print("Ground truth version: 3")

print("Temporal split version: 0")

print("Saved RF pipeline: VERIFIED")

print("Models retrained: 0")

print("Tables modified: 0")
