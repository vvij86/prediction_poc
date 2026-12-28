
# CELL 7 - DEV PROVISIONAL EXECUTION CONFIGURATION
# Configuration preview only - does not execute scoring

execution_mode = "FULL_WRITE"
input_mode = "FEATURE_TABLE"
scoring_date = "2025-10-31"
feature_delta_version = 31

ARGS = [
    "--execution-mode", execution_mode,
    "--input-mode", input_mode,
    "--scoring-date", scoring_date,
    "--feature-delta-version", str(feature_delta_version),

    "--candidate-shap-enabled",
    "--expected-booster-features", "546",
    "--expected-slot-count", "546",

    "--output-catalog", "mer_wealth_dev",
    "--output-schema", "mer_wealth_mra_mlops",
    "--output-table", "mlchurnoutput_provisional_dev",

    "--snapshot-mode", "MANUAL",
    "--persistence-mode", "APPLY",
    "--persistence-scope", "DEV_PROVISIONAL",
    "--write-enabled"
]

print("=== FULL WRITE CONFIGURATION ===")

for arg in ARGS:
    print(arg)

print("\nConfiguration prepared.")
print("Execution not started.")
