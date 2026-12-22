import importlib.util

print(
    "CatBoost available:",
    importlib.util.find_spec("catboost") is not None
)
