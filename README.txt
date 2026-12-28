DEST = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "mlchurnoutput_provisional_dev"
)

CATALOG = "mer_wealth_dev"
SCHEMA = "mer_wealth_dev.mer_wealth_mra_mlops"

print("=== TABLE PERMISSIONS ===")
display(spark.sql(f"SHOW GRANTS ON TABLE {DEST}"))

print("=== SCHEMA PERMISSIONS ===")
display(spark.sql(f"SHOW GRANTS ON SCHEMA {SCHEMA}"))

print("=== CATALOG PERMISSIONS ===")
display(spark.sql(f"SHOW GRANTS ON CATALOG {CATALOG}"))

print("=== CURRENT EXECUTION USER ===")
display(spark.sql("SELECT current_user() AS principal"))
