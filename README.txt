import json

sample_payload = {
    "dataframe_split": json.loads(
        test_input.iloc[[0]].to_json(
            orient="split",
            index=False,
            double_precision=15
        )
    )
}

print(json.dumps(sample_payload, indent=2))
