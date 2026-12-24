# Inspect actual dataset-related MLflow parameters

for key, value in sorted(baseline_params.items()):

    if any(
        keyword in key.lower()
        for keyword in [
            "table",
            "version",
            "dataset",
            "feature",
            "ground_truth",
            "split"
        ]
    ):
        print(f"{key}: {value}")
