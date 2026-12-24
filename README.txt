model_inventory = []

for _, row in comparison_3m.iterrows():

    run_id = row["run_id"]

    artifacts = [
        a.path
        for a in client.list_artifacts(run_id)
    ]

    model_inventory.append({
        "algorithm": row["algorithm"],
        "class_weighting": row["class_weighting"],
        "pipeline_saved": "pipeline_model" in artifacts,
        "preprocessing_saved": "preprocessing_model" in artifacts,
        "split_summary_saved":
            "dataset_and_split_summary.json" in artifacts,
        "inference_verification_saved":
            "inference_verification.json" in artifacts,
        "run_id": run_id
    })

display(pd.DataFrame(model_inventory))












candidate = comparison_3m[
    (comparison_3m["algorithm"] == "Random Forest")
    & (comparison_3m["class_weighting"] == "unweighted")
].iloc[0]

candidate_run_id = candidate["run_id"]

artifact_names = [
    "dataset_and_split_summary.json",
    "run_context_summary.json",
    "inference_verification.json"
]

for artifact_name in artifact_names:

    print("\n" + "=" * 80)
    print(artifact_name)

    artifact_data = mlflow.artifacts.load_dict(
        f"runs:/{candidate_run_id}/{artifact_name}"
    )

    pprint(artifact_data)

print("\nPipeline model contents:")

for artifact in client.list_artifacts(
    candidate_run_id,
    "pipeline_model"
):
    print(artifact.path)




    
