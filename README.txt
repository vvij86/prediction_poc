# CELL 46
# Recover existing model candidates from MLflow
# No retraining / no registration / no table writes

import mlflow
import pandas as pd

from mlflow.tracking import MlflowClient

client = MlflowClient()

RF_EXPERIMENT_ID = "1074067138973232"

XGB_ROUND1_RUN_ID = (
    "bbd61caa77594b79b520968abadf0b62"
)

XGB_ROUND2_BEST_TRIAL_ID = (
    "ff0dd124b7574c69a47859cc5ef55037"
)

LR_RUN_IDS = [
    "10eb51aa09e24c9aa2adc85d3cae2667",
    "3f140ff8be7e438190182fa5cb7cc167"
]

XGB_EXPERIMENT_ID = client.get_run(
    XGB_ROUND1_RUN_ID
).info.experiment_id

# --------------------------------------------------
# Inspect full-volume candidate runs
# --------------------------------------------------

candidate_runs = []

# Random Forest full-volume candidate

rf_runs = client.search_runs(
    experiment_ids=[RF_EXPERIMENT_ID],
    filter_string=(
        "tags.mlflow.runName = "
        "'mrt_rf_optuna_3m_full_candidate_round01'"
    ),
    max_results=20
)

for run in rf_runs:
    candidate_runs.append(
        ("Random Forest Optuna Full", run)
    )

# XGBoost Round 1 full-volume candidate

candidate_runs.append((
    "XGBoost Round 1 Full",
    client.get_run(XGB_ROUND1_RUN_ID)
))

# Check whether Round 2 saved anything
# before executor failure

round2_runs = client.search_runs(
    experiment_ids=[XGB_EXPERIMENT_ID],
    filter_string=(
        "tags.mlflow.runName = "
        "'mrt_xgb_round2_3m_full_candidate'"
    ),
    max_results=20
)

for run in round2_runs:
    candidate_runs.append(
        ("XGBoost Round 2 Full", run)
    )

# Logistic Regression reference candidates

for run_id in LR_RUN_IDS:
    try:
        candidate_runs.append((
            "Logistic Regression Reference",
            client.get_run(run_id)
        ))
    except Exception as exc:
        print("Unable to retrieve:", run_id, str(exc))

# --------------------------------------------------
# Recover metrics
# --------------------------------------------------

def get_value(run, *keys):

    for key in keys:

        if key in run.data.metrics:
            return run.data.metrics[key]

        if key in run.data.params:
            return run.data.params[key]

    return None


results = []

for model_name, run in candidate_runs:

    artifacts = client.list_artifacts(
        run.info.run_id
    )

    artifact_names = [
        artifact.path for artifact in artifacts
    ]

    precision = get_value(
        run, "precision", "best_precision",
        "validation_precision", "val_precision"
    )

    recall = get_value(
        run, "recall", "best_recall",
        "validation_recall", "val_recall"
    )

    f2 = get_value(
        run, "f2", "best_f2",
        "validation_f2", "f2_score"
    )

    if (
        f2 is None
        and precision is not None
        and recall is not None
    ):
        p = float(precision)
        r = float(recall)

        f2 = (
            5 * p * r / (4 * p + r)
            if (4 * p + r) > 0 else 0
        )

    results.append({

        "model": model_name,

        "run_id": run.info.run_id,

        "status": run.info.status,

        "candidate_complete": run.data.tags.get(
            "candidate_complete", "not_recorded"
        ),

        "sample_fraction": get_value(
            run, "sample_fraction"
        ),

        "threshold": get_value(
            run, "best_threshold",
            "selected_threshold", "threshold"
        ),

        "precision": precision,

        "recall": recall,

        "f2": f2,

        "pr_auc": get_value(
            run, "pr_auc", "best_pr_auc",
            "validation_pr_auc"
        ),

        "roc_auc": get_value(
            run, "roc_auc", "best_roc_auc",
            "validation_roc_auc"
        ),

        "false_negatives": get_value(
            run, "confusion_fn", "fn",
            "false_negatives"
        ),

        "false_positives": get_value(
            run, "confusion_fp", "fp",
            "false_positives"
        ),

        "validation_rows": get_value(
            run, "validation_row_count",
            "validation_rows"
        ),

        "max_recall_at_precision60": get_value(
            run, "max_recall_at_precision60"
        ),

        "model_uri": get_value(
            run, "candidate_model_uri",
            "model_uri"
        ),

        "artifacts": ", ".join(artifact_names)
    })

candidate_comparison_df = pd.DataFrame(results)

print("=" * 80)
print("EXISTING MODEL CANDIDATE RECOVERY")
print("=" * 80)

display(candidate_comparison_df)

print("\n=== DETAILED MLFLOW INFORMATION ===")

for model_name, run in candidate_runs:

    print("\nModel:", model_name)
    print("Run ID:", run.info.run_id)
    print("Status:", run.info.status)
    print("Metrics:", run.data.metrics)
    print("Parameters:", run.data.params)

print("\n" + "=" * 80)
print("MODEL CANDIDATE RECOVERY COMPLETED")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("=" * 80)
