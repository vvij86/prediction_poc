from importlib import reload
import ml_mscs_mrt_catboost

reload(ml_mscs_mrt_catboost)

from ml_mscs_mrt_catboost import (
    CatBoostExecutionConfig,
    train_multi_horizon_catboost
)

metrics = ml_mscs_mrt_catboost._shared_spark_metrics(
    spark,
    labels=[0, 0, 1, 1],
    probabilities=[0.1, 0.7, 0.6, 0.4],
    threshold=0.6,
)

pprint(metrics)

assert metrics["confusion_tp"] == 1
assert metrics["confusion_tn"] == 1
assert metrics["confusion_fp"] == 1
assert metrics["confusion_fn"] == 1
assert abs(metrics["precision"] - 0.5) < 1e-9
assert abs(metrics["recall"] - 0.5) < 1e-9
assert abs(metrics["f1"] - 0.5) < 1e-9
assert abs(metrics["roc_auc"] - 0.5) < 1e-9
assert 0.0 <= metrics["pr_auc"] <= 1.0

print("CatBoost metrics verification PASSED")
