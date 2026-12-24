cfg = MultiHorizonTreeConfig(
    algorithm="xgboost",
    baseline=MultiHorizonBaselineConfig(
        horizon_months=3,
        class_weighting="balanced",
        smoke_test=False
    )
)

print("=== XGBoost Configuration ===")
print(cfg.xgboost)

print("\n=== Data Preparation and Estimator ===")

lines = inspect.getsource(
    train_multi_horizon_tree_model
).splitlines()

for i, line in enumerate(lines, 1):
    if 15 <= i <= 85 or 120 <= i <= 150:
        print(f"{i}: {line}")
