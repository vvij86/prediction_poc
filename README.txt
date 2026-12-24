ml_mscs_mrt_model_comparison_execution




import mlflow
import pandas as pd

from pprint import pprint

experiment_id = "1074067138973232"

experiment = mlflow.set_experiment(
    experiment_id=experiment_id
)

print("Experiment ID:", experiment.experiment_id)
print("Experiment name:", experiment.name)









runs = mlflow.search_runs(
    experiment_ids=[experiment_id],
    filter_string="attributes.status = 'FINISHED'",
    order_by=["start_time DESC"],
    output_format="pandas"
)

print("Total completed MLflow runs:", len(runs))

columns = [
    "run_id",
    "tags.mlflow.runName",
    "params.algorithm",
    "params.horizon_months",
    "params.class_weighting",
    "params.smoke_test",
    "metrics.roc_auc",
    "metrics.pr_auc",
    "metrics.average_precision",
    "metrics.accuracy",
    "metrics.precision",
    "metrics.recall",
    "metrics.f1",
    "metrics.confusion_tp",
    "metrics.confusion_tn",
    "metrics.confusion_fp",
    "metrics.confusion_fn"
]

available_columns = [
    col for col in columns
    if col in runs.columns
]

display(runs[available_columns])








