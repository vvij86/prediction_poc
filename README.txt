# CELL 48
# Provisional model selection and configuration freeze
# No model registration
# No model retraining
# No table writes

import json
import math
from mlflow.tracking import MlflowClient

client = MlflowClient()

# --------------------------------------------------
# Selected model
# --------------------------------------------------

SELECTED_MODEL_NAME = "random_forest_optuna_3m"

SELECTED_RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

SELECTED_MODEL_URI = (
    f"runs:/{SELECTED_RUN_ID}/rf_optuna_full_pipeline"
)

SELECTED_THRESHOLD = 0.036
PREDICTION_HORIZON_MONTHS = 3

MIN_PRECISION = 0.60
TARGET_RECALL = 0.70
TARGET_F2 = 0.67
TARGET_PR_AUC = 0.60

# --------------------------------------------------
# Verify saved model run
# --------------------------------------------------

run = client.get_run(SELECTED_RUN_ID)

assert run.info.status == "FINISHED"

assert run.data.tags.get(
    "candidate_complete"
) == "true"

params = run.data.params
metrics = run.data.metrics

assert float(params["sample_fraction"]) == 1.0

assert int(params["horizon_months"]) == 3

assert math.isclose(
    float(params["selected_threshold"]),
    SELECTED_THRESHOLD,
    abs_tol=1e-10
)

assert int(metrics["train_row_count"]) == 8298008

assert int(metrics["validation_row_count"]) == 1750292

assert int(metrics["validation_positive_count"]) == 67610

assert int(metrics["final_feature_vector_dimension"]) == 546

assert params["candidate_model_uri"] == SELECTED_MODEL_URI

print("Selected model run verification: PASSED")

# --------------------------------------------------
# Verify model artifact
# --------------------------------------------------

model_artifacts = client.list_artifacts(
    SELECTED_RUN_ID,
    "rf_optuna_full_pipeline"
)

artifact_paths = [
    artifact.path for artifact in model_artifacts
]

assert any(
    path.endswith("/MLmodel")
    for path in artifact_paths
), "MLmodel artifact not found"

print("Saved model artifact verification: PASSED")

# --------------------------------------------------
# Verify saved threshold metrics
# --------------------------------------------------

threshold_path = client.download_artifacts(
    SELECTED_RUN_ID,
    "threshold_results.json"
)

with open(threshold_path, "r") as file:
    threshold_data = json.load(file)

matching_thresholds = [
    row
    for row in threshold_data["threshold_results"]
    if math.isclose(
        float(row["threshold"]),
        SELECTED_THRESHOLD,
        abs_tol=1e-10
    )
]

assert matching_thresholds, (
    "Selected threshold not found"
)

selected_result = matching_thresholds[0]

expected_counts = {
    "tp": 34464,
    "fp": 12678,
    "fn": 33146,
    "tn": 1670004
}

for key, expected in expected_counts.items():

    assert int(selected_result[key]) == expected, (
        f"Confusion matrix mismatch: {key}"
    )

assert float(selected_result["precision"]) >= MIN_PRECISION

print("Selected threshold verification: PASSED")
print("Validation population verification: PASSED")

# --------------------------------------------------
# Verify logged dataset lineage
# --------------------------------------------------

EXPECTED_TABLE_VERSIONS = {
    "features": 31,
    "ground_truth": 3,
    "temporal_split": 0
}

assert int(
    params["feature_source_version"]
) == EXPECTED_TABLE_VERSIONS["features"]

assert int(
    params["ground_truth_table_version"]
) == EXPECTED_TABLE_VERSIONS["ground_truth"]

assert int(
    params["temporal_split_table_version"]
) == EXPECTED_TABLE_VERSIONS["temporal_split"]

print("Logged dataset lineage verification: PASSED")

# --------------------------------------------------
# Business benchmark verification
# --------------------------------------------------

benchmark_results = {
    "precision_met": (
        metrics["precision"] >= MIN_PRECISION
    ),
    "recall_met": (
        metrics["recall"] >= TARGET_RECALL
    ),
    "f2_met": (
        metrics["f2"] >= TARGET_F2
    ),
    "pr_auc_met": (
        metrics["pr_auc"] >= TARGET_PR_AUC
    )
}

ALL_BENCHMARKS_MET = all(
    benchmark_results.values()
)

# --------------------------------------------------
# Freeze configuration
# --------------------------------------------------

MODEL_SELECTION_CONFIG = {

    "model_name": SELECTED_MODEL_NAME,

    "algorithm": "random_forest",

    "run_id": SELECTED_RUN_ID,

    "model_uri": SELECTED_MODEL_URI,

    "prediction_horizon_months": 3,

    "selected_threshold": SELECTED_THRESHOLD,

    "default_model_threshold": 0.5,

    "decision_rule": (
        "positive_class_score >= 0.036"
    ),

    "selection_objective": (
        "maximize_f2_subject_to_precision_floor"
    ),

    "minimum_precision": MIN_PRECISION,

    "target_recall": TARGET_RECALL,

    "target_f2": TARGET_F2,

    "target_pr_auc": TARGET_PR_AUC,

    "training_rows": 8298008,

    "validation_rows": 1750292,

    "feature_vector_dimension": 546,

    "feature_source_table": (
        params["feature_source_table"]
    ),

    "ground_truth_table": (
        params["ground_truth_table"]
    ),

    "temporal_split_table": (
        params["temporal_split_table"]
    ),

    "dataset_versions": EXPECTED_TABLE_VERSIONS,

    "validation_metrics": {

        "precision": metrics["precision"],

        "recall": metrics["recall"],

        "f1": metrics["f1"],

        "f2": metrics["f2"],

        "pr_auc": metrics["pr_auc"],

        "roc_auc": metrics["roc_auc"],

        "accuracy": metrics["accuracy"],

        "confusion_matrix": expected_counts
    },

    "benchmark_results": benchmark_results,

    "all_benchmarks_met": ALL_BENCHMARKS_MET,

    "selection_status": "provisional_dev_candidate",

    "independent_test_completed": False,

    "leakage_audit_completed": False,

    "model_registration_enabled": False,

    "production_approval": False,

    "production_write_enabled": False
}

print("\n=== SELECTED MODEL CONFIGURATION ===")

print(json.dumps(
    MODEL_SELECTION_CONFIG,
    indent=2
))

print("\n" + "=" * 80)
print("PROVISIONAL MODEL SELECTION COMPLETED")
print("=" * 80)

print("Selected algorithm: Random Forest")
print("Prediction horizon: 3 months")
print("Decision threshold:", SELECTED_THRESHOLD)
print("Model URI:", SELECTED_MODEL_URI)

print("Validation precision:", metrics["precision"])
print("Validation recall:", metrics["recall"])
print("Validation F2:", metrics["f2"])

print("All benchmarks achieved:", ALL_BENCHMARKS_MET)

print("Independent test: PENDING")
print("Leakage audit: PENDING")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")

print("=" * 80)
