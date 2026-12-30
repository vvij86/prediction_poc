from pyspark.sql import functions as F

source_df = spark.table(SOURCE_TABLE)

def get_column_metrics(df):
    return df.agg(
        F.count("*").alias("total_records"),

        F.count(
            F.col(COLUMN_NAME)
        ).alias("non_null_records"),

        F.count(
            F.when(
                F.col(COLUMN_NAME).isNull(), 1
            )
        ).alias("null_records"),

        F.count(
            F.when(
                F.trim(F.col(COLUMN_NAME)) == "", 1
            )
        ).alias("empty_records")
    )

before_df = (
    get_column_metrics(source_df)
    .withColumn("stage", F.lit("BEFORE_DECRYPTION"))
)

after_df = (
    get_column_metrics(decrypted_df)
    .withColumn("stage", F.lit("AFTER_DECRYPTION"))
)

comparison_df = before_df.unionByName(after_df)

display(
    comparison_df.select(
        "stage",
        "total_records",
        "non_null_records",
        "null_records",
        "empty_records"
    )
)
