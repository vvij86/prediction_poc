from pyspark.sql import functions as F

validation_df = decrypted_df.agg(
    F.count("*").alias("total_records"),
    F.count(F.col(COLUMN_NAME)).alias("non_null_records"),
    F.count(
        F.when(F.col(COLUMN_NAME).isNull(), 1)
    ).alias("null_records"),
    F.count(
        F.when(
            F.trim(F.col(COLUMN_NAME)) == "", 1
        )
    ).alias("empty_records")
)

display(validation_df)
