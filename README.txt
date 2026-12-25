# CELL 47
# Final saved model threshold comparison
# No retraining / no registration / no table writes

import json
import math
import pandas as pd

from mlflow.tracking import MlflowClient

client = MlflowClient()

MIN_PRECISION = 0.60
TARGET_RECALL = 0.70
TARGET_F2 = 0.67

EXPECTED_VALIDATION_ROWS = 1750292
EXPECTED_POSITIVES = 67610
EXPECTED_NEGATIVES = 1682682

RF_RUN_ID = "b9fdb8070a684c5ca0a6104297cb3fa6"

XGB_RUN_ID = "bbd61caa77594b79b520968abadf0b62"

SOURCES = [
    (
        "Random Forest Optuna Full",
        RF_RUN_ID,
        "threshold_results.json",
        "rf_optuna_full_pipeline"
    ),
    (
        "XGBoost Round 1 Full",
        XGB_RUN_ID,
        "full_volume_threshold_results.json",
        "xgb_optuna_full_candidate"
    )
]

# --------------------------------------------------
# Load existing MLflow artifacts
# --------------------------------------------------

def load_artifact_json(run_id, artifact_path):

    local_path = client.download_artifacts(
        run_id,
        artifact_path
    )

    with open(local_path, "r") as file:
        return json.load(file)


def get_number(record, *keys):

    for key in keys:

        value = record.get(key)

        if value is not None:

            try:
                number = float(value)

                if math.isfinite(number):
                    return number

            except (TypeError, ValueError):
                pass

    return None


# --------------------------------------------------
# Extract threshold records from different
# saved JSON structures
# --------------------------------------------------

def extract_records(obj):

    if isinstance(obj, dict):

        threshold = get_number(
            obj,
            "threshold",
            "best_threshold",
            "selected_threshold",
            "decision_threshold"
        )

        precision = get_number(
            obj, "precision", "best_precision"
        )

        recall = get_number(
            obj, "recall", "best_recall"
        )

        tp = get_number(
            obj, "tp", "confusion_tp",
            "true_positives"
        )

        fp = get_number(
            obj, "fp", "confusion_fp",
            "false_positives"
        )

        fn = get_number(
            obj, "fn", "confusion_fn",
            "false_negatives"
        )

        tn = get_number(
            obj, "tn", "confusion_tn",
            "true_negatives"
        )

        if threshold is not None and (
            (precision is not None and recall is not None)
            or all(v is not None for v in [tp, fp, fn, tn])
        ):
            yield obj

        for value in obj.values():
            yield from extract_records(value)

    elif isinstance(obj, list):

        for item in obj:
            yield from extract_records(item)


# --------------------------------------------------
# Normalize thresholds and verify population
# --------------------------------------------------

all_results = []

for model_name, run_id, artifact, model_path in SOURCES:

    run = client.get_run(run_id)

    assert run.info.status == "FINISHED", (
        f"Run not finished: {run_id}"
    )

    data = load_artifact_json(run_id, artifact)

    print("\nModel:", model_name)
    print("Artifact:", artifact)

    if isinstance(data, dict):
        print("Artifact keys:", list(data.keys()))

    records = list(extract_records(data))

    print("Threshold records found:", len(records))

    for record in records:

        threshold = get_number(
            record,
            "threshold",
            "best_threshold",
            "selected_threshold",
            "decision_threshold"
        )

        tp = get_number(
            record, "tp", "confusion_tp",
            "true_positives"
        )

        fp = get_number(
            record, "fp", "confusion_fp",
            "false_positives"
        )

        fn = get_number(
            record, "fn", "confusion_fn",
            "false_negatives"
        )

        tn = get_number(
            record, "tn", "confusion_tn",
            "true_negatives"
        )

        precision = get_number(
            record, "precision", "best_precision"
        )

        recall = get_number(
            record, "recall", "best_recall"
        )

        counts_available = all(
            v is not None for v in [tp, fp, fn, tn]
        )

        population_match = False

        if counts_available:

            total = tp + fp + fn + tn

            population_match = (
                total == EXPECTED_VALIDATION_ROWS
                and tp + fn == EXPECTED_POSITIVES
                and fp + tn == EXPECTED_NEGATIVES
            )

            precision = (
                tp / (tp + fp)
                if tp + fp > 0 else 0.0
            )

            recall = (
                tp / (tp + fn)
                if tp + fn > 0 else 0.0
            )

        if precision is None or recall is None:
            continue

        f2 = (
            5 * precision * recall
            / (4 * precision + recall)
            if 4 * precision + recall > 0 else 0.0
        )

        all_results.append({

            "model": model_name,

            "run_id": run_id,

            "model_uri": f"runs:/{run_id}/{model_path}",

            "threshold": threshold,

            "precision": precision,

            "recall": recall,

            "f2": f2,

            "pr_auc": run.data.metrics.get("pr_auc"),

            "roc_auc": run.data.metrics.get("roc_auc"),

            "tp": tp,

            "fp": fp,

            "fn": fn,

            "tn": tn,

            "predicted_churn": (
                tp + fp if counts_available else None
            ),

            "population_verified": population_match,

            "precision_constraint_met": (
                precision >= MIN_PRECISION
            ),

            "recall_target_met": (
                recall >= TARGET_RECALL
            ),

            "f2_target_met": (
                f2 >= TARGET_F2
            )
        })

assert all_results, "No threshold records recovered"

threshold_comparison_df = (
    pd.DataFrame(all_results)
    .drop_duplicates(
        subset=["model", "threshold", "precision", "recall"]
    )
)

# --------------------------------------------------
# Use population-verified results only
# --------------------------------------------------

verified_df = threshold_comparison_df[
    threshold_comparison_df["population_verified"]
].copy()

eligible_df = verified_df[
    verified_df["precision_constraint_met"]
].copy()

print("\n=== RECOVERED THRESHOLD COVERAGE ===")

display(
    threshold_comparison_df
    .groupby(
        ["model", "population_verified"]
    )
    .size()
    .reset_index(name="threshold_configurations")
)

print("\n=== BEST F2 BY MODEL (PRECISION >= 60%) ===")

best_by_model_df = (
    eligible_df
    .sort_values(
        ["f2", "recall", "pr_auc"],
        ascending=False
    )
    .groupby("model", sort=False)
    .head(1)
)

display(best_by_model_df)

print("\n=== MAXIMUM RECALL BY MODEL ===")

max_recall_by_model_df = (
    eligible_df
    .sort_values(
        ["recall", "f2", "precision"],
        ascending=False
    )
    .groupby("model", sort=False)
    .head(1)
)

display(max_recall_by_model_df)

# --------------------------------------------------
# Check target attainment
# --------------------------------------------------

benchmark_df = eligible_df[
    eligible_df["recall_target_met"]
    & eligible_df["f2_target_met"]
]

print("\n=== BENCHMARK SUMMARY ===")

print("Total recovered thresholds:",
      len(threshold_comparison_df))

print("Population-verified thresholds:",
      len(verified_df))

print("Precision-eligible thresholds:",
      len(eligible_df))

print("Recall / precision / F2 targets achieved:",
      len(benchmark_df) > 0)

# --------------------------------------------------
# Additional XGBoost metadata
# --------------------------------------------------

xgb_metadata = load_artifact_json(
    XGB_RUN_ID,
    "candidate_metadata.json"
)

print("\n=== XGBOOST CANDIDATE METADATA ===")

print(json.dumps(
    xgb_metadata,
    indent=2,
    default=str
)[:10000])

print("\n" + "=" * 80)
print("FINAL SAVED THRESHOLD COMPARISON COMPLETED")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("=" * 80)
