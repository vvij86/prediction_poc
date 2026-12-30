# Load the newly packaged serving model
api_model = mlflow.pyfunc.load_model(
    SERVING_MODEL_URI
)

print("Serving model reload: PASSED")

# Verify persisted model signature
api_model_info = mlflow.models.get_model_info(
    SERVING_MODEL_URI
)

assert api_model_info.signature is not None
assert api_model_info.signature.inputs is not None
assert api_model_info.signature.outputs is not None

print("Persisted model signature: PASSED")

# Prepare all 82 input features
api_input = synthetic_pdf[raw_features].copy()

for name in raw_features:

    if schema_map[name] != "string":

        api_input[name] = pd.to_numeric(
            api_input[name]
        ).astype("float64")

# Simulate REST API JSON serialization
request_payload = {
    "dataframe_records": json.loads(
        api_input.to_json(orient="records")
    )
}

json_input = pd.DataFrame(
    request_payload["dataframe_records"]
)

# Execute newly packaged model prediction
api_output = api_model.predict(json_input)

# Compare against original Spark model
validation_df = pd.DataFrame({
    "test_case": range(8),
    "spark_probability": spark_probabilities,
    "api_probability": api_output[
        "churn_probability"
    ].to_numpy(),
    "api_prediction": api_output[
        "churn_prediction"
    ].to_numpy()
})

validation_df["absolute_difference"] = np.abs(
    validation_df["spark_probability"] -
    validation_df["api_probability"]
)

display(validation_df)

# Verify probability parity
np.testing.assert_allclose(
    api_output["churn_probability"].to_numpy(),
    spark_probabilities,
    rtol=0,
    atol=1e-6
)

# Verify classification parity
expected_predictions = (
    spark_probabilities >= cfg["threshold"]
).astype("int64")

assert np.array_equal(
    api_output["churn_prediction"].to_numpy(),
    expected_predictions
)

print("\nAPI-compatible model validation: PASSED")

print(
    "Maximum probability difference:",
    validation_df["absolute_difference"].max()
)

print(
    "API input feature count:",
    len(raw_features)
)

print("\nModel is ready for registration testing")
