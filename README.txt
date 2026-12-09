xgb_config.num_workers = 2

xgb_result = train_preliminary_xgboost(
    spark=spark,
    config=xgb_config
)

print(xgb_result)
