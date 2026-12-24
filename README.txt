# Cell 10 - Threshold Optimisation Prerequisites

candidate_run = client.get_run(candidate_run_id)
params = candidate_run.data.params

table_configs = [
    ("feature_source_table", "feature_source_version"),
    ("ground_truth_table", "ground_truth_table_version"),
    ("temporal_split_table", "temporal_split_table_version")
]

for table_key, version_key in table_configs:

    table_name = params[table_key]
    version = int(params[version_key])

    print("\n" + "=" * 70)
    print("Table:", table_name)
    print("Version:", version)

    df = (
        spark.read
        .option("versionAsOf", version)
        .table(table_name)
    )

    df.printSchema()

print("\n=== AVAILABLE MODEL ARTIFACTS ===")

for artifact in client.list_artifacts(candidate_run_id):
    print(artifact.path)

print("\n=== INSPECTION COMPLETED ===")
