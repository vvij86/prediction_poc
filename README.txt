sys.argv = [
    str(script_path),
    "--execution-mode", execution_mode,
    "--input-mode", input_mode,
    "--scoring-date", scoring_date,
    "--feature-delta-version", str(feature_delta_version),
    "--smoke-limit", str(smoke_limit),
    "--candidate-shap-enabled",
    "--expected-booster-features", "546",
    "--expected-slot-count", "546"
]
