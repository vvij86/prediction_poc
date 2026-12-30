import uuid
from pyspark.sql import functions as F

# Prepare a small validation sample
source_df = spark.table(SOURCE_TABLE).select(COLUMN_NAME)

sample_df = (
    source_df.filter(F.col(COLUMN_NAME).isNotNull())
    .limit(80)
    .unionByName(
        source_df.filter(F.col(COLUMN_NAME).isNull())
        .limit(20)
    )
    .withColumn("encrypted_before", F.col(COLUMN_NAME))
)

view_name = "_pii_validation_" + uuid.uuid4().hex

sample_df.createOrReplaceTempView(view_name)

try:
    validated_df = decrypt_table(
        source_table_name=view_name,
        columns_to_decrypt=[COLUMN_NAME],
        secret_scope="mer_dev_wealth_mscs_scope",
        secret_key_name="key_mongo_sql_pass",
        key_encoding="passphrase-sha256",
        input_format="base64",
        select_columns=["encrypted_before", COLUMN_NAME]
    )

    before = F.col("encrypted_before")
    after = F.col(COLUMN_NAME)

    result = validated_df.agg(
        F.count("*").alias("total_records"),

        F.count(before).alias("encrypted_non_null"),

        F.count(after).alias("decrypted_non_null"),

        F.count(F.when(
            before.isNull(), 1
        )).alias("original_nulls"),

        F.count(F.when(
            before.isNotNull() & after.isNull(), 1
        )).alias("unexpected_nulls"),

        F.count(F.when(
            before.isNotNull() & after.isNotNull() &
            (before == after), 1
        )).alias("unchanged_values"),

        F.count(F.when(
            before.isNull() & after.isNotNull(), 1
        )).alias("unexpected_non_nulls")

    ).first().asDict()

    for name, value in result.items():
        print(f"{name}: {value}")

    assert result["encrypted_non_null"] > 0
    assert result["unexpected_nulls"] == 0
    assert result["unchanged_values"] == 0
    assert result["unexpected_non_nulls"] == 0

    print("\nPII DECRYPTION SMOKE TEST: PASSED")

finally:
    spark.catalog.dropTempView(view_name)
