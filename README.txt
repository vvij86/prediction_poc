import mlflow
import pandas as pd
import numpy as np
import subprocess

# Download registered model version 1
registered_uri = (
    f"models:/{REGISTERED_MODEL_NAME}/1"
)

model_dir = test_dir / "registered_model"
model_dir.mkdir(exist_ok=True)

local_model_path = mlflow.artifacts.download_artifacts(
    artifact_uri=registered_uri,
    dst_path=str(model_dir)
)

print("Registered model downloaded successfully")

# Reuse our existing synthetic API test inputs
test_input = pd.DataFrame(api_input).copy()

expected_probabilities = np.array([
    row["expected_probability"]
    for row in reference_results
], dtype=float)

assert test_input.shape == (8, 82)
assert len(expected_probabilities) == len(test_input)

input_path = test_dir / "test_input.pkl"
expected_path = test_dir / "expected_probabilities.npy"

test_input.to_pickle(input_path)
np.save(expected_path, expected_probabilities)

# Test inside the isolated MLflow 3.19.0 environment
subprocess.run(
    [
        venv_python,
        "-I",
        "-c",
        """
import sys
import mlflow
import pandas as pd
import numpy as np

model_path, input_path, expected_path = sys.argv[1:]

print("Testing MLflow version:", mlflow.__version__)

model = mlflow.pyfunc.load_model(model_path)

print("Model reload: PASSED")

inputs = pd.read_pickle(input_path)
expected = np.load(expected_path)

output = model.predict(inputs)

actual = output["churn_probability"].to_numpy(dtype=float)
predictions = output["churn_prediction"].to_numpy(dtype=int)

expected_predictions = (expected >= 0.64).astype(int)

comparison = pd.DataFrame({
    "spark_probability": expected,
    "python_probability": actual,
    "absolute_difference": np.abs(expected - actual),
    "churn_prediction": predictions
})

print(comparison.to_string(index=False))

np.testing.assert_allclose(
    actual,
    expected,
    rtol=0,
    atol=1e-7
)

np.testing.assert_array_equal(
    predictions,
    expected_predictions
)

print("Maximum probability difference:",
      np.max(np.abs(expected - actual)))

print("Probability comparison: PASSED")
print("Classification comparison: PASSED")

print("MLFLOW 3.19.0 MODEL COMPATIBILITY: PASSED")
""",
        str(local_model_path),
        str(input_path),
        str(expected_path)
    ],
    check=True
)
