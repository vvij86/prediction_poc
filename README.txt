# ============================================================
# CELL 41 - RANDOM FOREST RECALL-FOCUSED ANALYSIS
# Reuse saved full candidate threshold results
# No training or scoring
# ============================================================

import time
import json
import mlflow
import pandas as pd

from mlflow.tracking import MlflowClient

start_time = time.time()

client = MlflowClient()

EXPERIMENT_ID = "1074067138973232"

RUN_NAME = "mrt_rf_optuna_3m_full_candidate_round01"

runs = client.search_runs(
    experiment_ids=[EXPERIMENT_ID],

    filter_string=(
        f"tags.mlflow.runName = '{RUN_NAME}'"
        " AND tags.candidate_complete = 'true'"
        " AND attributes.status = 'FINISHED'"
    ),

    order_by=["attributes.start_time DESC"],

    max_results=10
)

assert runs, "Completed RF full candidate not found"

run = runs[0]

run_id = run.info.run_id

assert int(
    run.data.params["feature_source_version"]
) == 31

assert int(
    run.data.metrics["validation_row_count"]
) == 1750292

assert int(
    run.data.metrics["validation_positive_count"]
) == 67610

print("=" * 70)
print("RANDOM FOREST RECALL-FOCUSED ANALYSIS")
print("=" * 70)

print("Run ID:", run_id)

artifact_path = client.download_artifacts(
    run_id,
    "threshold_results.json"
)

with open(artifact_path, "r") as file:
    artifact = json.load(file)

df = pd.DataFrame(
    artifact["threshold_results"]
)

assert (
    df["tp"] + df["fn"] == 67610
).all()

assert (
    df["tp"] + df["tn"] + df["fp"] + df["fn"]
    == 1750292
).all()

df = df[df["predicted_churn"] > 0].copy()

print("Threshold configurations:", len(df))

print("PR-AUC:", run.data.metrics["pr_auc"])

print("ROC-AUC:", run.data.metrics["roc_auc"])


# ============================================================
# 1. Maximum recall under precision constraints
# ============================================================

precision_results = []

for minimum_precision in [
    0.99, 0.95, 0.90, 0.80,
    0.70, 0.60, 0.50, 0.40,
    0.30, 0.20, 0.10
]:

    eligible = df[
        df["precision"] >= minimum_precision
    ]

    if eligible.empty:

        precision_results.append({
            "minimum_precision": minimum_precision,
            "constraint_met": False
        })

        continue

    best = eligible.sort_values(
        ["recall", "f2", "precision"],
        ascending=False
    ).iloc[0]

    precision_results.append({

        "minimum_precision": minimum_precision,
        "constraint_met": True,

        "threshold": best["threshold"],

        "precision": best["precision"],
        "recall": best["recall"],
        "f1": best["f1"],
        "f2": best["f2"],

        "tp": int(best["tp"]),
        "fp": int(best["fp"]),
        "fn": int(best["fn"]),
        "tn": int(best["tn"]),

        "predicted_churn": int(
            best["predicted_churn"]
        ),

        "predicted_churn_pct":
            best["predicted_churn_pct"]
    })

rf_precision_scenarios_df = pd.DataFrame(
    precision_results
)

print("\n=== MAXIMUM RECALL BY PRECISION FLOOR ===")

display(rf_precision_scenarios_df)


# ============================================================
# 2. Maximum precision at required recall levels
# ============================================================

recall_results = []

for target_recall in [
    0.50, 0.60, 0.70, 0.80, 0.90, 0.95
]:

    eligible = df[
        df["recall"] >= target_recall
    ]

    if eligible.empty:

        recall_results.append({
            "target_recall": target_recall,
            "target_met": False
        })

        continue

    best = eligible.sort_values(
        ["precision", "f2", "recall"],
        ascending=False
    ).iloc[0]

    recall_results.append({

        "target_recall": target_recall,
        "target_met": True,

        "threshold": best["threshold"],

        "recall": best["recall"],
        "precision": best["precision"],
        "f1": best["f1"],
        "f2": best["f2"],

        "tp": int(best["tp"]),
        "fp": int(best["fp"]),
        "fn": int(best["fn"]),

        "predicted_churn": int(
            best["predicted_churn"]
        ),

        "predicted_churn_pct":
            best["predicted_churn_pct"],

        "precision_60_pct_met": bool(
            best["precision"] >= 0.60
        )
    })

rf_recall_scenarios_df = pd.DataFrame(
    recall_results
)

print("\n=== MAXIMUM PRECISION BY RECALL TARGET ===")

display(rf_recall_scenarios_df)


# ============================================================
# 3. Recall under retention campaign capacity
# ============================================================

capacity_results = []

for capacity_pct in [1, 2, 3, 5, 10, 15, 20]:

    eligible = df[
        df["predicted_churn_pct"] <= capacity_pct
    ]

    if eligible.empty:
        continue

    best = eligible.sort_values(
        ["recall", "precision", "f2"],
        ascending=False
    ).iloc[0]

    capacity_results.append({

        "campaign_capacity_pct": capacity_pct,

        "threshold": best["threshold"],

        "precision": best["precision"],
        "recall": best["recall"],
        "f2": best["f2"],

        "tp": int(best["tp"]),
        "fp": int(best["fp"]),
        "fn": int(best["fn"]),

        "predicted_churn": int(
            best["predicted_churn"]
        ),

        "actual_campaign_pct":
            best["predicted_churn_pct"]
    })

rf_capacity_scenarios_df = pd.DataFrame(
    capacity_results
)

print("\n=== RETENTION CAMPAIGN CAPACITY ANALYSIS ===")

display(rf_capacity_scenarios_df)


# ============================================================
# 4. Benchmark verification
# ============================================================

benchmarks = df[
    (df["recall"] >= 0.70)
    & (df["precision"] >= 0.60)
    & (df["f2"] >= 0.67)
]

print("\n" + "=" * 70)

print("RANDOM FOREST RECALL ANALYSIS COMPLETED")

print("=" * 70)

print(
    "All benchmarks achieved:",
    not benchmarks.empty
)

print(
    "Eligible benchmark configurations:",
    len(benchmarks)
)

print("Models trained: 0")
print("Models registered: 0")

print(
    "Runtime (seconds):",
    round(time.time() - start_time, 2)
)
