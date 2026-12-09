import inspect
import ml_mscs_mrt_xgboost_model as xgb_model

print(xgb_model.__file__)

for name, obj in inspect.getmembers(xgb_model):
    if obj.__module__ == xgb_model.__name__:
        if not name.startswith("_"):
            if inspect.isfunction(obj) or inspect.isclass(obj):
                print(name, inspect.signature(obj))
