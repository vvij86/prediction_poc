ml_mscs_mrt_model_serving_setup




import mlflow
from mlflow.tracking import MlflowClient

RUN_ID = "1f2d5675c7ed478ca55cbdb5eff4f790"

client = MlflowClient()

run = client.get_run(RUN_ID)

print("MLflow version:", mlflow.__version__)
print("Run ID:", RUN_ID)
print("Run name:", run.data.tags.get("mlflow.runName"))
print("Run status:", run.info.status)

print("\nAvailable artifacts:")

for artifact in client.list_artifacts(RUN_ID):
    print(
        artifact.path,
        "| Directory:", artifact.is_dir
    )



    
