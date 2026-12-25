# CELL 56 - ST000 Member Source Churn Analysis

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BASE = "mer_wealth_dev.mer_wealth_mra_mlops"

CHECK_DATES = [
    "2024-12-31",
    "2025-01-31",
    "2025-05-31",
    "2025-06-30",
    "2025-10-31",
    "2025-11-30"
]

st000_features = (
    spark.read.format("delta")
    .option("versionAsOf", 31)
    .table(f"{BASE}.member_retention_features_v2")
    .filter(F.col("database_code") == "ST000")
    .filter(F.col("as_of_date").isin(CHECK_DATES))
    .select(
        "account_id",
        "as_of_date",
        "member_source"
    )
)

split_data = (
    spark.read.format("delta")
    .option("versionAsOf", 0)
    .table(
        f"{BASE}.member_retention_temporal_split_assignment_1m_2m_3m"
    )
    .filter(F.col("as_of_date").isin(CHECK_DATES))
    .select(
        "account_id",
        "as_of_date",
        "split_type",
        "target_churn_3m"
    )
)

st000_analysis = (
    st000_features.join(
        split_data,
        ["account_id", "as_of_date"],
        "inner"
    )
    .groupBy(
        "as_of_date",
        "split_type",
        "member_source"
    )
    .agg(
        F.count("*").alias("population"),
        F.sum(
            F.when(F.col("target_churn_3m") == 1, 1)
            .otherwise(0)
        ).alias("actual_churn")
    )
)

w = Window.partitionBy("as_of_date")

st000_analysis = (
    st000_analysis
    .withColumn(
        "churn_rate_pct",
        F.round(
            F.col("actual_churn") /
            F.col("population") * 100, 4
        )
    )
    .withColumn(
        "churn_share_pct",
        F.round(
            F.col("actual_churn") /
            F.sum("actual_churn").over(w) * 100, 4
        )
    )
)

source_result = st000_analysis.toPandas()

print("=== ST000 POPULATION AND CHURN SUMMARY ===")

print(
    source_result.groupby("as_of_date")[
        ["population", "actual_churn"]
    ].sum().to_string()
)

print("\n=== ST000 MEMBER SOURCE ANALYSIS ===")

display(
    source_result.sort_values(
        ["as_of_date", "actual_churn"],
        ascending=[True, False]
    )
)

print("\nModels trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
