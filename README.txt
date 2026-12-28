DEST = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "mlchurnoutput_provisional_dev"
)

REF = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_churn_model_output"
)

if spark.catalog.tableExists(DEST):
    raise RuntimeError(
        f"Table already exists: {DEST}. No changes made."
    )

ref_schema = spark.table(REF).schema

expected = [
    "accountID",
    "monthkey",
    "fundID",
    "membernumber",
    "fundjoindate",
    "model_version",
    "ML Scoring Date",
    "churn_probability",
    "risk_band",
    "primary_churn_driver",
    "additional_churn_drivers",
    "retention_category",
    "current_account_fum_amount",
    "audit_load_timestamp",
    "audit_run_id"
]

assert ref_schema.fieldNames() == expected, \
    "Reference schema does not match expected contract"

ddl = ", ".join(
    f"`{f.name}` {f.dataType.simpleString().upper()}"
    + ("" if f.nullable else " NOT NULL")
    for f in ref_schema.fields
)

spark.sql(f"""
    CREATE TABLE {DEST} ({ddl})
    USING DELTA
    TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name'
    )
""")

created = spark.table(DEST)

assert created.count() == 0, "Destination is not empty"
assert created.schema == ref_schema or [
    (f.name, f.dataType, f.nullable)
    for f in created.schema.fields
] == [
    (f.name, f.dataType, f.nullable)
    for f in ref_schema.fields
], "Schema mismatch"

print("=== OUTPUT TABLE CREATED ===")
print("Table:", DEST)
print("Columns:", len(created.columns))
print("Rows:", created.count())

created.printSchema()
