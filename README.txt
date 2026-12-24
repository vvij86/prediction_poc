# Cell 8 - Candidate Model Validation

import pandas as pd

run = client.get_run(candidate_run_id)

print("Candidate Model: Random Forest - Unweighted")
print("Prediction Horizon: 3 Months")
print("Run ID:", candidate_run_id)
print("Run Status:", run.info.status)

# 1. Candidate comparison summary
print("\n=== CANDIDATE SUMMARY ===")

display(
    comparison_3m[
        (comparison_3m["algorithm"] == "Random Forest")
        & (comparison_3m["class_weighting"] == "unweighted")
    ]
)

# 2. All recorded evaluation metrics
print("\n=== EVALUATION METRICS ===")

display(pd.DataFrame(
    sorted(run.data.metrics.items()),
    columns=["metric", "value"]
))

# 3. Training configuration
print("\n=== MODEL PARAMETERS ===")

display(pd.DataFrame(
    sorted(run.data.params.items()),
    columns=["parameter", "value"]
))

# 4. Verification-related metadata
print("\n=== VERIFICATION METADATA ===")

keywords = [
    "verif", "leakage", "qa", "coverage",
    "threshold", "split", "churn", "horizon"
]

metadata = []

for source, values in [
    ("parameter", run.data.params),
    ("tag", run.data.tags)
]:
    for key, value in values.items():
        if any(k in key.lower() for k in keywords):
            metadata.append((source, key, value))

display(pd.DataFrame(
    metadata,
    columns=["source", "key", "value"]
))

print("\n=== VALIDATION REVIEW COMPLETED ===")
