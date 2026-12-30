sample_rows = (
    decrypted_df
    .select(COLUMN_NAME)
    .limit(20)
    .collect()
)

non_null_count = sum(
    1 for row in sample_rows
    if row[COLUMN_NAME] is not None
)

print("Sample records:", len(sample_rows))
print("Non-null results:", non_null_count)

assert non_null_count > 0, "No non-null results"

print("Decryption execution completed")
