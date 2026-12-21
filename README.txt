for number, query in enumerate(queries, start=1):
    print(f"Validation {number}")
    display(spark.sql(query))
