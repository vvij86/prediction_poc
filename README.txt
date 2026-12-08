import inspect
import ml_mscs_mrt_baseline_model as baseline

print(baseline.__file__)

for name, obj in inspect.getmembers(baseline):
    if inspect.isfunction(obj) and obj.__module__ == baseline.__name__:
        if not name.startswith("_"):
            print(name, inspect.signature(obj))
