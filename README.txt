import importlib
import sys

print("Python version:", sys.version)

for name in ["xgboost", "optuna", "sklearn", "mlflow"]:
    try:
        module = importlib.import_module(name)
        print(f"{name}: {module.__version__}")
    except ImportError:
        print(f"{name}: NOT INSTALLED")
