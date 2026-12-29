table_name = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "mlchurnoutput_provisional_dev"
)

df_output = spark.table(table_name)

print("Total records:", df_output.count())
print("Total columns:", len(df_output.columns))

df_output.printSchema()

display(df_output.limit(10))
