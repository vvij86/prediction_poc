
# CELL 7 - BATCH DEPENDENCY PREFLIGHT

import importlib
import time

execution = importlib.import_module(
    "05_ml_mscs_mrt_batch_execution"
)

print("Execution module:", execution.__file__)

PREFLIGHT_ARGS = [
    "--execution-mode", "FULL_DRY_RUN",
    "--input-mode", "FEATURE_TABLE",
    "--source-layer", "BRONZE",

    "--scoring-date", "2025-10-31",
    "--feature-delta-version", "31",
    "--snapshot-mode", "MANUAL",

    "--candidate-shap-enabled",
    "--expected-booster-features", "546",
    "--expected-slot-count", "546",

    "--output-catalog", "mer_wealth_dev",
    "--output-schema", "mer_wealth_mra_mlops",
    "--output-table", "mlchurnoutput_provisional_dev",

    "--persistence-mode", "DRY_RUN",
    "--persistence-scope", "DEV_PROVISIONAL",

    "--preflight"
]

print("=== STARTING READ-ONLY PREFLIGHT ===")
print("Database writes: DISABLED")
print("Model scoring: DISABLED")

start = time.perf_counter()

execution.main(PREFLIGHT_ARGS)

elapsed = time.perf_counter() - start

print("\n=== PREFLIGHT COMPLETED ===")
print(f"Elapsed time: {elapsed:.2f} seconds")
