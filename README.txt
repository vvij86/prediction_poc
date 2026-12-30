import json
import mlflow
import mlflow.spark
import xgboost

print("MLflow version:", mlflow.__version__)
print("XGBoost version:", xgboost.__version__)
print("Spark version:", spark.version)

# Load existing trained pipeline
fitted_pipeline = mlflow.spark.load_model(MODEL_URI)

print("\nPipeline loaded successfully")

# Inspect fitted stages
for i, stage in enumerate(fitted_pipeline.stages):
    print(i, type(stage).__name__)

# Get the existing trained XGBoost model
xgb_stage = fitted_pipeline.stages[-1]

assert hasattr(xgb_stage, "get_booster"), (
    "Expected fitted XGBoost model not found"
)

# Extract the trained booster
booster = xgb_stage.get_booster()

print("\nBooster extracted successfully")
print("Booster input features:", booster.num_features())
print("Best iteration:", booster.attr("best_iteration"))

booster_config = json.loads(booster.save_config())

print(
    "Objective:",
    booster_config["learner"]["objective"]["name"]
)

print("\nExisting trained model verified")
