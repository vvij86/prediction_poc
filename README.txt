# Cell 22 - Inspect existing training configuration

import inspect

import ml_mscs_mrt_multi_horizon_tree_models as tree_models

from ml_mscs_mrt_baseline_model import (
    MultiHorizonBaselineConfig
)

print("=== Baseline Configuration ===")
print(inspect.signature(MultiHorizonBaselineConfig))

print("\n=== Tree Model Configuration ===")
print(inspect.signature(tree_models.MultiHorizonTreeConfig))

print("\n=== Hyperparameter Configuration Classes ===")

for name in dir(tree_models):

    if "hyperparam" in name.lower():

        obj = getattr(tree_models, name)

        if inspect.isclass(obj):

            print("\nClass:", name)
            print(inspect.signature(obj))

print("\n=== Training Function ===")

print(
    inspect.signature(
        tree_models.train_multi_horizon_tree_model
    )
)
