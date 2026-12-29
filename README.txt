from pyspark.sql import functions as F

# 1. Snapshot and model version validation
display(
    df_output.groupBy("monthkey", "model_version")
    .count()
    .orderBy("monthkey")
)

# 2. Data quality checks
display(
    df_output.agg(
        F.count("*").alias("total_records"),

        F.countDistinct("accountID", "monthkey")
        .alias("unique_account_snapshots"),

        (
            F.count("*")
            - F.countDistinct("accountID", "monthkey")
        ).alias("duplicate_records"),

        F.count(
            F.when(F.col("churn_probability").isNull(), 1)
        ).alias("null_probabilities"),

        F.count(
            F.when(F.col("risk_band").isNull(), 1)
        ).alias("null_risk_bands"),

        F.min("churn_probability").alias("min_probability"),
        F.max("churn_probability").alias("max_probability")
    )
)

# 3. Risk band distribution
display(
    df_output.groupBy("risk_band")
    .count()
    .orderBy(F.desc("count"))
)
