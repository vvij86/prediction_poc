from mlflow.tracking import MlflowClient

client = MlflowClient()

run = client.get_run("1f2d5675c7ed478ca55cbdb5eff4f790")
exp = client.get_experiment(run.info.experiment_id)

print("Experiment Name:", exp.name)
print("Experiment ID:", exp.experiment_id)
print("Run Name:", run.data.tags.get("mlflow.runName"))
print("Run ID:", run.info.run_id)
print("Metrics:", run.data.metrics)
