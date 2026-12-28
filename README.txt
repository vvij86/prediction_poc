
# CELL 6 - DEV PROVISIONAL PREFLIGHT

CATALOG = "mer_wealth_dev"
SCHEMA = "mer_wealth_mra_mlops"

REFERENCE_TABLE = (
    f"{CATALOG}.{SCHEMA}."
    "member_retention_churn_model_output"
)

TARGET_TABLE = (
    f"{CATALOG}.{SCHEMA}."
    "mlchurnoutput_provisional_dev"
)

SCORING_DATE = "2025-10-31"
FEATURE_DELTA_VERSION = 31

print("=== DEV PROVISIONAL PREFLIGHT ===")

print("\n1. Execution identity")
display(spark.sql("SELECT current_user() AS execution_user"))

print("\n2. Catalog permissions")
display(spark.sql(f"SHOW GRANTS ON CATALOG {CATALOG}"))

print("\n3. Schema permissions")
display(
    spark.sql(
        f"SHOW GRANTS ON SCHEMA {CATALOG}.{SCHEMA}"
    )
)

print("\n4. Reference table schema")
reference_df = spark.table(REFERENCE_TABLE)
reference_df.printSchema()

print("\n5. Reference table properties")
display(
    spark.sql(f"SHOW TBLPROPERTIES {REFERENCE_TABLE}")
)

print("\n6. Target table existence")

target_exists = spark.catalog.tableExists(TARGET_TABLE)

print("Target exists:", target_exists)

if target_exists:
    print("\nTarget grants")
    display(
        spark.sql(f"SHOW GRANTS ON TABLE {TARGET_TABLE}")
    )

    print("\nTarget schema")
    spark.table(TARGET_TABLE).printSchema()

    print("\nTarget properties")
    display(
        spark.sql(f"SHOW TBLPROPERTIES {TARGET_TABLE}")
    )
else:
    print("Target is not currently visible.")
    print("Review inherited permissions before creation.")

print("\n7. Execution configuration")
print("Scoring date:", SCORING_DATE)
print("Feature Delta version:", FEATURE_DELTA_VERSION)
print("Destination:", TARGET_TABLE)
print("Persistence scope: DEV_PROVISIONAL")
print("Database writes: DISABLED")

print("\nPREFLIGHT INFORMATION COLLECTION COMPLETED")
print("Permission and mapping review still required.")
