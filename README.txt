
# CELL 11 - EXISTING SAMPLE MAPPING COMPARISON

from pyspark.sql import functions as F

sample = (
    spark.table(
        "mer_wealth_dev.mer_wealth_mra_mlops."
        "member_retention_churn_model_output"
    )
    .filter(F.col("monthkey") == 202510)
)

print("=== POWER BI SAMPLE COMPARISON ===")

sample_stats = sample.agg(
    F.count("*").alias("sample_rows"),
    F.countDistinct("accountID").alias("unique_accounts"),
    F.count(
        F.when(F.col("accountID").isNull(), 1)
    ).alias("null_account_ids")
).first().asDict()

print(sample_stats)

if (
    sample_stats["sample_rows"] > 0
    and sample_stats["sample_rows"] == sample_stats["unique_accounts"]
    and sample_stats["null_account_ids"] == 0
):
    comparison = features.alias("f").join(
        sample.alias("s"),
        F.col("f.account_id") == F.col("s.accountID"),
        "full_outer"
    )

    display(
        comparison.agg(
            F.count(F.when(
                F.col("f.account_id").isNotNull()
                & F.col("s.accountID").isNotNull(), 1
            )).alias("matched_accounts"),

            F.count(F.when(
                F.col("s.accountID").isNull(), 1
            )).alias("missing_in_sample"),

            F.count(F.when(
                F.col("f.account_id").isNull(), 1
            )).alias("missing_in_features"),

            F.count(F.when(
                F.col("f.account_id").isNotNull()
                & F.col("s.accountID").isNotNull()
                & ~F.col("f.member_id").eqNullSafe(
                    F.col("s.membernumber")
                ), 1
            )).alias("membernumber_mismatches"),

            F.count(F.when(
                F.col("f.account_id").isNotNull()
                & F.col("s.accountID").isNotNull()
                & ~F.col("f.fund_id").eqNullSafe(
                    F.col("s.fundID")
                ), 1
            )).alias("fundid_mismatches")
        )
    )
else:
    print("Sample comparison unavailable for this snapshot.")

print("Database writes: DISABLED")
