import json
import time
import pandas as pd
import numpy as np
from mlflow.deployments import get_deploy_client

ENDPOINT_NAME = "mscs-mrt-xgboost-3m-dev-candidate"

# Use our existing synthetic test data
payload = {
    "dataframe_split": json.loads(
        test_input.to_json(
            orient="split",
            index=False,
            double_precision=15
        )
    )
}

# Connect to the actual serving endpoint
deploy_client = get_deploy_client("databricks")

start_time = time.perf_counter()

response = deploy_client.predict(
    endpoint=ENDPOINT_NAME,
    inputs=payload
)

elapsed_time = time.perf_counter() - start_time

print("API request: SUCCESS")
print("Response time (seconds):", round(elapsed_time, 3))

# Convert response into a dataframe
endpoint_output = pd.DataFrame(response["predictions"])

actual_probabilities = endpoint_output[
    "churn_probability"
].to_numpy(dtype=float)

actual_predictions = endpoint_output[
    "churn_prediction"
].to_numpy(dtype=int)

expected_predictions = (
    expected_probabilities >= 0.64
).astype(int)

comparison = pd.DataFrame({
    "test_case": range(len(expected_probabilities)),
    "spark_probability": expected_probabilities,
    "api_probability": actual_probabilities,
    "api_prediction": actual_predictions,
    "absolute_difference": np.abs(
        expected_probabilities - actual_probabilities
    )
})

display(comparison)

# Validate probability and classification parity
np.testing.assert_allclose(
    actual_probabilities,
    expected_probabilities,
    rtol=0,
    atol=1e-7
)

np.testing.assert_array_equal(
    actual_predictions,
    expected_predictions
)

print("Maximum probability difference:",
      comparison["absolute_difference"].max())

print("Probability comparison: PASSED")
print("Classification comparison: PASSED")
print("\nREST API END-TO-END TEST: PASSED")
