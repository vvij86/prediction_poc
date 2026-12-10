from ml_mscs_mrt_xgboost_model import (
    XGBoostModelConfig,
    train_preliminary_xgboost
)

xgb_config = XGBoostModelConfig(
    n_estimators=100,
    max_depth=6,
    learning_rate=0.1,
    subsample=0.8,
    colsample_bytree=0.8,
    tree_method="hist",
    random_state=42,
    classification_threshold=0.5,
    num_workers=2
)

print(xgb_config)


========


xgb_result = train_preliminary_xgboost(
    spark=spark,
    config=xgb_config
)

print(xgb_result)
