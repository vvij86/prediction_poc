source_df = spark.table(SOURCE_TABLE)

print("Available columns:")
for field in source_df.schema.fields:
    print(f"{field.name}: {field.dataType.simpleString()}")
