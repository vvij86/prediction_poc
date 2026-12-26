import json
from mlflow.tracking import MlflowClient

RUN_ID = "1f2d5675c7ed478ca55cbdb5eff4f790"

client = MlflowClient()

artifact_names = [
    "dev_feature_contract.json",
    "dev_scoring_contract.json",
    "dev_candidate_metadata.json"
]

print("=== SAVED MODEL CONTRACT VERIFICATION ===")

for artifact_name in artifact_names:

    print("\n" + "=" * 60)
    print("Artifact:", artifact_name)

    local_path = client.download_artifacts(
        RUN_ID,
        artifact_name
    )

    with open(local_path, "r") as f:
        artifact_data = json.load(f)

    print("JSON type:", type(artifact_data).__name__)

    if isinstance(artifact_data, dict):

        print("Top-level keys:", list(artifact_data.keys()))

        for key, value in artifact_data.items():

            if isinstance(value, list):

                print(f"{key}: list, length={len(value)}")

                if key == "feature_schema":
                    print("Schema sample:", value[:2])

            elif isinstance(value, dict):

                print(f"{key}: dictionary")
                print("Nested keys:", list(value.keys())[:10])

            elif isinstance(value, (str, int, float, bool)):

                if key in [
                    "model_name",
                    "model_status",
                    "prediction_horizon_months",
                    "horizon_months",
                    "threshold",
                    "selected_threshold",
                    "classification_threshold"
                ]:
                    print(f"{key}: {value}")
                else:
                    print(f"{key}: {type(value).__name__}")

            else:
                print(f"{key}: {type(value).__name__}")

print("\n=== CONTRACT VERIFICATION COMPLETED ===")
