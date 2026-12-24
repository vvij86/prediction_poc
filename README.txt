# Cell 28 - Logistic Regression Tuning Precheck
# Self-contained

import inspect
import mlflow

from mlflow.tracking import MlflowClient

import ml_mscs_mrt_baseline_model as lr_module

client = MlflowClient()

experiment_id = "1074067138973232"

baseline_name = (
    "mrt_preliminary_baseline_logreg_3m_unweighted"
)

# 1. Recover original Logistic Regression run

matched_runs = client.search_runs(
    experiment_ids=[experiment_id],
    filter_string=(
        "attributes.status = 'FINISHED' "
        f"AND tags.`mlflow.runName` = '{baseline_name}'"
    )
)

assert len(matched_runs) == 1, (
    f"Expected one baseline run, found {len(matched_runs)}"
)

lr_baseline_run = matched_runs[0]

lr_baseline_run_id = lr_baseline_run.info.run_id

print("Original LR baseline:", lr_baseline_run_id)


# 2. Inspect logged hyperparameters

print("\n=== LOGGED MODEL PARAMETERS ===")

for key, value in sorted(
    lr_baseline_run.data.params.items()
):

    if any(
        keyword in key.lower()
        for keyword in [
            "model",
            "reg",
            "elastic",
            "iter",
            "standardization",
            "tolerance",
            "threshold"
        ]
    ):

        print(f"{key}: {value}")


# 3. Inspect hyperparameter artifact if available

artifact_paths = [
    artifact.path
    for artifact in client.list_artifacts(
        lr_baseline_run_id
    )
]

if "model_hyperparameters.json" in artifact_paths:

    print("\n=== HYPERPARAMETER ARTIFACT ===")

    print(
        mlflow.artifacts.load_dict(
            f"runs:/{lr_baseline_run_id}/"
            "model_hyperparameters.json"
        )
    )


# 4. Inspect configuration and training signatures

print("\n=== CONFIGURATION AND TRAINING SIGNATURES ===")

for name in dir(lr_module):

    obj = getattr(lr_module, name)

    if getattr(obj, "__module__", None) != lr_module.__name__:

        continue

    if (
        inspect.isclass(obj)
        or inspect.isfunction(obj)
    ) and any(
        keyword in name.lower()
        for keyword in [
            "config",
            "hyperparam",
            "train",
            "logistic"
        ]
    ):

        try:

            print(
                f"{name}: {inspect.signature(obj)}"
            )

        except (TypeError, ValueError):

            pass


# 5. Inspect Logistic Regression estimator configuration

print("\n=== LOGISTIC REGRESSION ESTIMATOR CONFIG ===")

source_lines = inspect.getsource(
    lr_module
).splitlines()

for index, line in enumerate(source_lines):

    if "LogisticRegression(" in line:

        print("\n".join(
            source_lines[
                max(0, index - 3):index + 20
            ]
        ))

print("\nLR TUNING PRECHECK COMPLETED")
