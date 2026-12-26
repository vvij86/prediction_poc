import mlflow
import xgboost

print("MLflow:", getattr(mlflow, "__version__", "Unknown"))
print("XGBoost:", getattr(xgboost, "__version__", "Unknown"))
