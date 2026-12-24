# Cell 14 - XGBoost Balanced Threshold Optimisation

# 1. Identify existing XGBoost Balanced run

xgb_candidate = comparison_3m[
    (comparison_3m["algorithm"] == "XGBoost")
    & (comparison_3m["class_weighting"] == "balanced")
]

assert len(xgb_candidate) == 1

xgb_balanced_run_id = xgb_candidate.iloc[0]["run_id"]

xgb_run = client.get_run(xgb_balanced_run_id)
xgb_params = xgb_run.data.params

print("XGBoost Balanced Run:", xgb_balanced_run_id)

# 2. Confirm dataset compatibility

rf_params = client.get_run(candidate_run_id).data.params

comparison_keys = [
    "feature_source_table",
    "feature_source_version",
    "ground_truth_table",
    "ground_truth_table_version",
    "temporal_split_table",
    "temporal_split_table_version",
    "target_column",
    "prediction_horizon",
    "train_split_name",
    "validation_split_name"
]

for key in comparison_keys:

    assert key in xgb_params, f"Missing XGBoost parameter: {key}"
    assert key in rf_params, f"Missing RF parameter: {key}"

    assert xgb_params[key] == rf_params[key], (
        f"Dataset configuration mismatch: {key}"
    )

print("Dataset compatibility checks PASSED")

# 3. Load existing XGBoost pipeline

xgb_balanced_model = mlflow.spark.load_model(
    f"runs:/{xgb_balanced_run_id}/pipeline_model"
)

print("XGBoost Balanced pipeline loaded")

# 4. Inference smoke test

xgb_smoke = (
    xgb_balanced_model.transform(smoke_df)
    .select(
        vector_to_array(F.col("probability"))[1]
            .alias("churn_score"),
        "prediction"
    )
    .toPandas()
)

assert len(xgb_smoke) == 32
assert xgb_smoke["churn_score"].between(0, 1).all()

print("XGBoost inference smoke test PASSED")

display(xgb_smoke)

# 5. Full validation threshold optimisation

xgb_balanced_threshold_results = evaluate_pipeline(
    xgb_balanced_model,
    xgb_balanced_run_id
)

display(xgb_balanced_threshold_results)
