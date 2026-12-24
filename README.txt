import inspect

print("=== Tree Configuration ===")
print(inspect.signature(MultiHorizonTreeConfig))

print("\n=== Baseline Configuration ===")
print(inspect.signature(MultiHorizonBaselineConfig))

print("\n=== Training Function ===")
print(inspect.signature(train_multi_horizon_tree_model))

print("\n=== Source File ===")
print(inspect.getfile(train_multi_horizon_tree_model))

print("\n=== Relevant Training Logic ===")

source = inspect.getsource(
    train_multi_horizon_tree_model
)

for i, line in enumerate(source.splitlines(), 1):
    if any(k in line.lower() for k in [
        "load", "prepare", "split", "valid",
        "holdout", "test", "weight", "params",
        "fit", "evaluate", "return"
    ]):
        print(f"{i}: {line}")
