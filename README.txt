# Cell 11 - Inspect Dataset Column Names

for table_key, version_key in table_configs:

    table_name = params[table_key]
    version = int(params[version_key])

    source_df = (
        spark.read
        .option("versionAsOf", version)
        .table(table_name)
    )

    print("\n" + "=" * 60)
    print(table_key)
    print("Total columns:", len(source_df.columns))

    if table_key == "feature_source_table":
        print("First 10 columns:")
        print(source_df.columns[:10])
    else:
        print("All columns:")
        print(source_df.columns)
