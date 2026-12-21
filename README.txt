sample_df = spark.table(config.feature_table).limit(10)

predictions = loaded_model.transform(sample_df)

display(
    predictions.select("prediction", "probability")
)
