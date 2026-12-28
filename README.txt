
# CELL 9 - FEATURE INPUT POPULATION VALIDATION

from pyspark.sql import functions as F

FEATURE_TABLE = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_features_v2"
)

FEATURE_VERSION = 31
SCORING_DATE = "2025-10-31"

features = (
    spark.read
    .format("delta")
    .option("versionAsOf", FEATURE_VERSION)
    .table(FEATURE_TABLE)
    .filter(
        F.to_date(F.col("as_of_date")) ==
        F.lit(SCORING_DATE).cast("date")
    )
)

print("=== FEATURE POPULATION VALIDATION ===")
print("Feature table:", FEATURE_TABLE)
print("Delta version:", FEATURE_VERSION)
print("Scoring date:", SCORING_DATE)
print("Total columns:", len(features.columns))

population = features.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("account_id").alias("unique_accounts"),
    F.count(
        F.when(F.col("account_id").isNull(), 1)
    ).alias("null_account_ids")
).first().asDict()

population["duplicate_account_rows"] = (
    population["total_records"]
    - population["null_account_ids"]
    - population["unique_accounts"]
)

for key, value in population.items():
    print(f"{key}: {value:,}")

print("\n=== AVAILABLE MAPPING COLUMNS ===")

for name in features.columns:
    if any(keyword in name.lower() for keyword in [
        "member",
        "fund_id",
        "fund_join",
        "fum",
        "monthkey",
        "account_id",
        "as_of_date"
    ]):
        print(name)

population_passed = (
    population["total_records"] > 0
    and population["null_account_ids"] == 0
    and population["duplicate_account_rows"] == 0
)

print("\nPopulation validation passed:", population_passed)
print("Database writes: DISABLED")
