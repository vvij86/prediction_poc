import json

ARTIFACT_PATH = "xgb_temporal_cv_3m_dev_pipeline"
MODEL_URI = f"runs:/{RUN_ID}/{ARTIFACT_PATH}"

print("Model URI:", MODEL_URI)

# Inspect saved pipeline contents
print("\nPipeline artifacts:")

pipeline_artifacts = client.list_artifacts(
    RUN_ID,
    ARTIFACT_PATH
)

for artifact in pipeline_artifacts:
    print(artifact.path)

# Inspect existing model metadata
print("\nModel metadata:")

try:
    model_info = mlflow.models.get_model_info(MODEL_URI)

    print("Model flavors:", list(model_info.flavors))
    print("Existing signature:", model_info.signature)

except Exception as e:
    print("Metadata inspection failed:", type(e).__name__)
    print(str(e))

# Read existing feature and scoring contracts
contracts = {}

for file_name in [
    "dev_feature_contract.json",
    "dev_scoring_contract.json",
    "dev_candidate_metadata.json"
]:
    local_path = client.download_artifacts(
        RUN_ID,
        file_name
    )

    with open(local_path, "r") as file:
        contracts[file_name] = json.load(file)

    print(f"\n{file_name}:")

    contract = contracts[file_name]

    if isinstance(contract, dict):
        for key, value in contract.items():
            print(key, ":", type(value).__name__)

            if "threshold" in key.lower():
                if isinstance(value, (int, float)):
                    print("Threshold value:", value)
    else:
        print("Contract type:", type(contract).__name__)
