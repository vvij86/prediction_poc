from pyspark.sql import functions as F

display(
    df_output.groupBy("risk_band")
    .agg(
        F.count("*").alias("total_accounts"),

        F.min("churn_probability")
        .alias("min_probability"),

        F.max("churn_probability")
        .alias("max_probability"),

        F.round(F.avg("churn_probability"), 4)
        .alias("avg_probability"),

        F.count(
            F.when(
                F.col("primary_churn_driver").isNull() |
                (F.trim(F.col("primary_churn_driver")) == ""),
                1
            )
        ).alias("missing_primary_drivers"),

        F.count(
            F.when(F.col("retention_category").isNull(), 1)
        ).alias("null_retention_category")
    )
)
