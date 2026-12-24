# Cell 21 - Retrieve shortlisted model hyperparameters

shortlisted_models = best_thresholds[
    (
        best_thresholds["algorithm"].isin([
            "Random Forest",
            "Logistic Regression"
        ])
        & (
            best_thresholds["class_weighting"]
            == "unweighted"
        )
    )
    |
    (
        (best_thresholds["algorithm"] == "XGBoost")
        & (
            best_thresholds["class_weighting"]
            == "balanced"
        )
    )
].copy()

print("Shortlisted models:", len(shortlisted_models))

for _, row in shortlisted_models.iterrows():

    rid = row["run_id"]

    print("\n" + "=" * 80)
    print("Algorithm:", row["algorithm"])
    print("Weighting:", row["class_weighting"])
    print("Run ID:", rid)
    print("Selected threshold:", row["threshold"])

    run = client.get_run(rid)

    print("\nLogged parameters:")
    pprint(run.data.params)

    artifacts = [
        a.path
        for a in client.list_artifacts(rid)
    ]

    if "model_hyperparameters.json" in artifacts:

        print("\nModel hyperparameters:")

        pprint(
            mlflow.artifacts.load_dict(
                f"runs:/{rid}/model_hyperparameters.json"
            )
        )
