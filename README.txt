from ml_mscs_mrt_baseline_model import (
    BaselineModelConfig,
    train_preliminary_baseline_logistic_regression
)

import inspect

print(inspect.signature(BaselineModelConfig))
print(BaselineModelConfig())
