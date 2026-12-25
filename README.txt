# CELL 55 - Database-wise Monthly Churn Analysis

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BASE = "mer_wealth_dev.mer_wealth_mra_mlops"

features_db = (
    spark.read.format("delta")
    .option("versionAsOf", 31)
    .table(f"{BASE}.member_retention_features_v2")
    .select(
        "account_id",
        "as_of_date",
        "database_code"
    )
    .withColumn("_feature_matched", F.lit(1))
)

assignments = (
    spark.read.format("delta")
    .option("versionAsOf", 0)
    .table(
        f"{BASE}.member_retention_temporal_split_assignment_1m_2m_3m"
    )
    .select(
        "account_id",
        "as_of_date",
        "split_type",
        "target_churn_3m"
    )
    .withColumn("split_type", F.upper("split_type"))
    .filter(
        F.col("split_type").isin(
            "TRAIN", "VALIDATION", "TEST"
        )
    )
)

analysis_df = assignments.join(
    features_db,
    ["account_id", "as_of_date"],
    "left"
)

monthly_database = (
    analysis_df
    .groupBy(
        "split_type",
        "as_of_date",
        "database_code"
    )
    .agg(
        F.count("*").alias("population"),
        F.sum(
            F.when(F.col("target_churn_3m") == 1, 1)
            .otherwise(0)
        ).alias("actual_churn"),

        F.sum(
            F.when(F.col("_feature_matched").isNull(), 1)
            .otherwise(0)
        ).alias("unmatched_rows"),

        F.sum(
            F.when(
                F.col("target_churn_3m").isNull() |
                (~F.col("target_churn_3m").isin(0, 1)),
                1
            ).otherwise(0)
        ).alias("invalid_labels")
    )
)

w = Window.partitionBy("split_type", "as_of_date")

monthly_database = (
    monthly_database
    .withColumn(
        "churn_rate_pct",
        F.round(
            F.col("actual_churn") /
            F.col("population") * 100, 4
        )
    )
    .withColumn(
        "population_share_pct",
        F.round(
            F.col("population") /
            F.sum("population").over(w) * 100, 4
        )
    )
    .withColumn(
        "churn_share_pct",
        F.when(
            F.sum("actual_churn").over(w) > 0,
            F.round(
                F.col("actual_churn") /
                F.sum("actual_churn").over(w) * 100, 4
            )
        )
    )
)

# Only aggregated results are collected
result = monthly_database.toPandas()

print("=== POPULATION VERIFICATION ===")

population_check = (
    result.groupby("split_type")[
        ["population", "unmatched_rows", "invalid_labels"]
    ].sum()
)

print(population_check.to_string())

expected = {
    "TRAIN": 8298008,
    "VALIDATION": 1750292,
    "TEST": 1689119
}

for split, count in expected.items():
    assert population_check.loc[split, "population"] == count

assert population_check["unmatched_rows"].sum() == 0
assert population_check["invalid_labels"].sum() == 0

print("Population verification: PASSED")

print("\n=== DATABASE-WISE MONTHLY CHURN ===")

display(
    result.sort_values(
        ["as_of_date", "actual_churn"],
        ascending=[True, False]
    )
)

print("\nModels trained: 0")
print("Tables modified: 0")
print("Models registered: 0")
