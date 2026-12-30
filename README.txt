import uuid
from pyspark.sql import functions as F

LANDING_TABLE = (
    "mer_wealth_dev.mer_wealth_landing_edge."
    "mscs_mrt_account_money_inflow"
)

MATCH_KEYS = ["fundId", "accountID", "sequenceNo"]

PII_SECRET_SCOPE = "mer_dev_wealth_mscs_scope"
PII_SECRET_KEY_NAME = "key_mongo_sql_pass"

normalized_df = spark.table(SOURCE_TABLE)
landing_df = spark.table(LANDING_TABLE)

# Select a small set of candidate transaction keys
sample_keys = (
    normalized_df
    .filter(F.col(COLUMN_NAME).isNotNull())
    .dropna(subset=MATCH_KEYS)
    .select(*MATCH_KEYS)
    .limit(200)
    .distinct()
)

# Retain only uniquely identifiable transactions
def unique_records(df, value_alias):
    return (
        df.join(sample_keys, MATCH_KEYS, "left_semi")
        .groupBy(*MATCH_KEYS)
        .agg(
            F.count("*").alias("record_count"),
            F.first(COLUMN_NAME).alias(value_alias)
        )
        .filter(F.col("record_count") == 1)
        .drop("record_count")
    )

encrypted = unique_records(
    normalized_df, COLUMN_NAME
)

original = unique_records(
    landing_df, "original_value"
)

# Match corresponding transactions
matched = (
    encrypted.join(original, MATCH_KEYS, "inner")
    .filter(F.col(COLUMN_NAME).isNotNull())
    .filter(F.col("original_value").isNotNull())
    .limit(100)
)

view_name = "_pii_compare_" + uuid.uuid4().hex

matched.createOrReplaceTempView(view_name)

try:
    validated = decrypt_table(
        source_table_name=view_name,
        columns_to_decrypt=[COLUMN_NAME],
        secret_scope=PII_SECRET_SCOPE,
        secret_key_name=PII_SECRET_KEY_NAME,
        key_encoding="passphrase-sha256",
        input_format="base64",
        select_columns=[
            *MATCH_KEYS,
            "original_value",
            COLUMN_NAME
        ]
    )

    is_match = F.col("original_value").eqNullSafe(
        F.col(COLUMN_NAME)
    )

    result = validated.agg(
        F.count("*").alias("total_records"),
        F.count(F.when(is_match, 1)).alias("matches"),
        F.count(F.when(~is_match, 1)).alias("mismatches")
    ).first().asDict()

    total = result["total_records"]
    matches = result["matches"]

    print("Compared records:", total)
    print("Exact matches:", matches)
    print("Mismatches:", result["mismatches"])

    assert total > 0, "No comparable records found"

    print("Match percentage:", round(
        matches * 100 / total, 2
    ))

    assert result["mismatches"] == 0, "Mismatch detected"

    print("\nPII DECRYPTION ACCURACY TEST: PASSED")

finally:
    spark.catalog.dropTempView(view_name)
