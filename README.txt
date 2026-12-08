config = BaselineModelConfig()

result = train_preliminary_baseline_logistic_regression(
    spark=spark,
    config=config
)

display(result)
