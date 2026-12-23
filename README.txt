experiment_id = "1074067138973232"

experiment = mlflow.get_experiment(experiment_id)

mlflow.set_experiment(experiment_id=experiment_id)

print("Experiment ID:", experiment.experiment_id)
print("Experiment name:", experiment.name)
