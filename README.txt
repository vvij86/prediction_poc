from mlflow.tracking import MlflowClient

client = MlflowClient()

for _, row in comparison_3m.iterrows():

    run_id = row["run_id"]
    run = client.get_run(run_id)

    print("=" * 80)
    print("Algorithm:", row["algorithm"])
    print("Weighting:", row["class_weighting"])
    print("Run ID:", run_id)
    print("Artifact URI:", run.info.artifact_uri)

    print("\nAvailable artifacts:")

    for artifact in client.list_artifacts(run_id):
        print(artifact.path)

    outputs = getattr(run, "outputs", None)

    if outputs is not None:
        print("\nModel outputs:")
        print(outputs)

    print("\nLogged parameters:")
    pprint(run.data.params)
