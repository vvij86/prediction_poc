import importlib
import ml_mscs_mrt_baseline_model as baseline

importlib.reload(baseline)

from ml_mscs_mrt_baseline_model import (
    BaselineModelConfig,
    train_preliminary_baseline_logistic_regression
)



≈======

config = BaselineModelConfig()

print(config)


========


result = train_preliminary_baseline_logistic_regression(
    spark=spark,
    config=config
)

display(result)
