import mlflow.spark

run_id = smoke_1m["run_id"]
model_uri = f"runs:/{run_id}/pipeline_model"

loaded_model = mlflow.spark.load_model(model_uri)

print("Model reload successful")
print(type(loaded_model).__name__)
