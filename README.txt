# ============================================================
# CELL 33 - RANDOM FOREST OPTUNA TUNING PRECHECK
# 3-month horizon
# Self-contained / cluster restart safe
# ============================================================

import inspect
import importlib
import mlflow
import pyspark

from mlflow.tracking import MlflowClient

EXPERIMENT_ID = "1074067138973232"

print("=" * 70)
print("RANDOM FOREST OPTUNA TUNING PRECHECK")
print("=" * 70)

# ============================================================
# 1. Verify runtime and Optuna availability
# ============================================================

print("\n=== RUNTIME VERSIONS ===")

print("Spark version:", spark.version)

print("PySpark version:", pyspark.__version__)

print("MLflow version:", mlflow.__version__)

try:

    import optuna

    OPTUNA_AVAILABLE = True

    print("Optuna version:", optuna.__version__)

except ImportError:

    OPTUNA_AVAILABLE = False

    print("Optuna is not installed")

# ============================================================
# 2. Load existing training framework
# ============================================================

baseline_module = importlib.import_module(
    "ml_mscs_mrt_baseline_model"
)

tree_models = importlib.import_module(
    "ml_mscs_mrt_multi_horizon_tree_models"
)

baseline_module = importlib.reload(baseline_module)

tree_models = importlib.reload(tree_models)

print("\n=== TRAINING MODULES ===")

print(
    "Baseline module:",
    baseline_module.__file__
)

print(
    "Tree models module:",
    tree_models.__file__
)

# ============================================================
# 3. Inspect available configuration parameters
# ============================================================

print("\n=== BASELINE CONFIGURATION ===")

print(
    inspect.signature(
        baseline_module.MultiHorizonBaselineConfig
    )
)

print("\n=== RANDOM FOREST CONFIGURATION ===")

print(
    inspect.signature(
        tree_models.RandomForestHyperparameters
    )
)

print("\n=== TREE MODEL CONFIGURATION ===")

print(
    inspect.signature(
        tree_models.MultiHorizonTreeConfig
    )
)

print("\n=== TRAINING FUNCTION ===")

print(
    inspect.signature(
        tree_models.train_multi_horizon_tree_model
    )
)

# ============================================================
# 4. Retrieve original Random Forest baseline
# ============================================================

client = MlflowClient()

baseline_run_name = (
    "mrt_preliminary_random_forest_3m_unweighted"
)

runs = client.search_runs(

    experiment_ids=[EXPERIMENT_ID],

    filter_string=(

        "attributes.status = 'FINISHED' "

        f"AND tags.`mlflow.runName` = '{baseline_run_name}'"

    )

)

assert len(runs) == 1, (
    f"Expected one finished baseline run, "
    f"found {len(runs)}"
)

rf_baseline_run = runs[0]

rf_baseline_params = rf_baseline_run.data.params

rf_baseline_metrics = rf_baseline_run.data.metrics

print("\n=== ORIGINAL RANDOM FOREST BASELINE ===")

print("Run ID:", rf_baseline_run.info.run_id)

for metric in [

    "roc_auc",

    "pr_auc",

    "accuracy",

    "precision",

    "recall",

    "f1"

]:

    print(

        metric,

        rf_baseline_metrics.get(metric)

    )

# ============================================================
# 5. Verify dataset versions
# ============================================================

print("\n=== DATASET VERSION VERIFICATION ===")

dataset_checks = [

    (
        "feature_source_table",
        "feature_source_version",
        29
    ),

    (
        "ground_truth_table",
        "ground_truth_table_version",
        3
    ),

    (
        "temporal_split_table",
        "temporal_split_table_version",
        0
    )

]

all_versions_verified = True

for table_key, version_key, expected in dataset_checks:

    table_name = rf_baseline_params[table_key]

    logged_version = int(
        rf_baseline_params[version_key]
    )

    quoted_table = ".".join(

        f"`{part}`"

        for part in table_name.split(".")

    )

    current_version = int(

        spark.sql(
            f"DESCRIBE HISTORY {quoted_table} LIMIT 1"
        )

        .select("version")

        .first()["version"]

    )

    verified = (

        logged_version == expected

        and current_version == expected

    )

    all_versions_verified = (

        all_versions_verified and verified

    )

    print("\nTable:", table_name)

    print("Expected version:", expected)

    print("Logged version:", logged_version)

    print("Current version:", current_version)

    print(
        "Verification:",
        "PASSED" if verified else "FAILED"
    )

# ============================================================
# 6. Verify training and validation population
# ============================================================

print("\n=== ORIGINAL DATASET POPULATION ===")

population_metrics = [

    "train_row_count",

    "train_positive_count",

    "train_negative_count",

    "validation_row_count",

    "validation_positive_count",

    "validation_negative_count",

    "final_feature_vector_dimension"

]

for metric in population_metrics:

    print(

        metric,

        rf_baseline_metrics.get(metric)

    )

assert int(
    rf_baseline_metrics["train_row_count"]
) == 8298008

assert int(
    rf_baseline_metrics["validation_row_count"]
) == 1750292

assert int(
    rf_baseline_metrics["validation_positive_count"]
) == 67610

print("Population verification: PASSED")

# ============================================================
# 7. Inspect Random Forest estimator configuration
# ============================================================

print("\n=== RANDOM FOREST ESTIMATOR CONFIGURATION ===")

source_lines = inspect.getsource(
    tree_models
).splitlines()

for index, line in enumerate(source_lines):

    if "RandomForestClassifier(" in line:

        print(

            "\n".join(

                source_lines[
                    max(0, index - 5):index + 25
                ]

            )

        )

# ============================================================
# 8. Inspect available sampling and run-name controls
# ============================================================

print("\n=== SAMPLING AND TRAINING CONTROLS ===")

keywords = [

    "smoke_test",

    "sample_fraction",

    "sample_fraction_per_class",

    "sample_ratio",

    "mlflow_run_name",

    "class_weighting"

]

for keyword in keywords:

    matching_lines = [

        line.strip()

        for line in source_lines

        if keyword in line

    ]

    print("\nParameter:", keyword)

    if matching_lines:

        for line in matching_lines[:6]:

            print(line)

    else:

        print("Not found in tree model module")

# ============================================================
# 9. Planned optimization objectives
# ============================================================

print("\n=== OPTUNA OPTIMIZATION OBJECTIVES ===")

print("Prediction horizon: 3 months")

print("Primary metric: F2 score")

print("Target recall: 0.70")

print("Minimum desired precision: 0.60")

print("Secondary ranking metric: PR-AUC")

print("Execution mode: Sequential")

print("Proposed Optuna time budget: 7200 seconds")

print("TEST and QA data: Excluded")

# ============================================================
# 10. Final readiness summary
# ============================================================

print("\n" + "=" * 70)

print("RANDOM FOREST OPTUNA PRECHECK SUMMARY")

print("=" * 70)

print(

    "Optuna availability:",

    "PASSED" if OPTUNA_AVAILABLE else "FAILED"

)

print("Training framework: PASSED")

print(

    "Dataset verification:",

    "PASSED" if all_versions_verified else "FAILED"

)

print("Baseline verification: PASSED")

print("Population verification: PASSED")

if OPTUNA_AVAILABLE and all_versions_verified:

    print("\nRANDOM FOREST OPTUNA PRECHECK PASSED")

else:

    print("\nRANDOM FOREST OPTUNA PRECHECK REQUIRES FIXES")

print("Models trained: 0")

print("Models registered: 0")

print("=" * 70)
