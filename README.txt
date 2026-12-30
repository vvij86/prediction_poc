from pyspark.sql import functions as F

feature_table = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_features_v2"
)

history_df = spark.sql(
    f"DESCRIBE HISTORY {feature_table}"
)

display(
    history_df
    .filter(F.col("version").between(28, 31))
    .select(
        "version",
        "timestamp",
        "operation",
        "userMetadata"
    )
    .orderBy(F.desc("version"))
)









%sql
SELECT
    as_of_date,
    COUNT(*) AS total_records,
    COUNT(DISTINCT account_id) AS unique_accounts,
    COUNT(*) - COUNT(DISTINCT account_id)
        AS duplicate_records
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
VERSION AS OF 31
WHERE as_of_date = DATE '2025-10-31'
GROUP BY as_of_date;
