# Cell 15 - XGBoost Unweighted Threshold Optimisation

xgb_unweighted_candidate = comparison_3m[
    (comparison_3m["algorithm"] == "XGBoost")
    & (comparison_3m["class_weighting"] == "unweighted")
]

assert len(xgb_unweighted_candidate) == 1

xgb_unweighted_run_id = (
    xgb_unweighted_candidate.iloc[0]["run_id"]
)

unweighted_run = client.get_run(xgb_unweighted_run_id)
unweighted_params = unweighted_run.data.params

print("XGBoost Unweighted Run:", xgb_unweighted_run_id)

# 1. Dataset compatibility

for key in comparison_keys:

    assert key in unweighted_params
    assert unweighted_params[key] == rf_params[key], (
        f"Dataset configuration mismatch: {key}"
    )

print("Dataset compatibility checks PASSED")

# 2. Load existing model

xgb_unweighted_model = mlflow.spark.load_model(
    f"runs:/{xgb_unweighted_run_id}/pipeline_model"
)

print("XGBoost Unweighted pipeline loaded")

# 3. Smoke test

unweighted_smoke = (
    xgb_unweighted_model.transform(smoke_df)
    .select(
        vector_to_array(F.col("probability"))[1]
            .alias("churn_score"),
        "prediction"
    )
    .toPandas()
)

assert len(unweighted_smoke) == 32
assert unweighted_smoke["churn_score"].between(0, 1).all()

print("Inference smoke test PASSED")

display(unweighted_smoke)

# 4. Threshold optimisation

xgb_unweighted_threshold_results = evaluate_pipeline(
    xgb_unweighted_model,
    xgb_unweighted_run_id
)

display(xgb_unweighted_threshold_results)
