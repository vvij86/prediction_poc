import optuna
import numpy as np
import mlflow
import pandas as pd
import json

from pyspark import StorageLevel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.feature import Bucketizer
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# ==================================================
# 1. Configuration
# ==================================================

TRAIN_FRACTION = 0.25
N_TRIALS = 5
SEED = 42

threshold_grid = np.arange(201) / 200.0

full_train = globals().get("opt_train_full", opt_train)
full_best = globals().get("opt_best_full", opt_best)

mlflow.autolog(disable=True)

# ==================================================
# 2. Checkpoint previous results
# ==================================================

with mlflow.start_run(
    run_name="xgb_optuna_full_checkpoint",
    nested=mlflow.active_run() is not None
):
    mlflow.log_params(study_f2.best_params)
    mlflow.log_metrics(full_best["metrics"])

    mlflow.log_dict(
        {
            "trials": json.loads(
                study_f2.trials_dataframe().to_json(
                    orient="records",
                    date_format="iso"
                )
            )
        },
        "optuna_checkpoint.json"
    )

# ==================================================
# 3. Prepare sampled training dataset
# ==================================================

sample_train = full_train.sampleBy(
    "label",
    fractions={
        0.0: TRAIN_FRACTION,
        1.0: TRAIN_FRACTION
    },
    seed=SEED
).persist(StorageLevel.DISK_ONLY)

sample_counts = sample_train.groupBy(
    "label"
).count().collect()

assert len(sample_counts) == 2

sample_total = sum(r["count"] for r in sample_counts)
validation_total = sum(r["count"] for r in val_counts)

print("Sampled TRAIN:", sample_counts)
print("Training rows:", sample_total)
print("Validation rows:", validation_total)

full_train.unpersist()

sample_best = {"score": -np.inf}

# ==================================================
# 4. Optuna objective
# ==================================================

def sample_objective(trial):

    hp = {
        "n_estimators": trial.suggest_int(
            "n_estimators", 100, 250, step=50
        ),
        "max_depth": trial.suggest_int(
            "max_depth", 4, 7
        ),
        "learning_rate": trial.suggest_float(
            "learning_rate", 0.02, 0.15, log=True
        ),
        "subsample": trial.suggest_float(
            "subsample", 0.65, 1.0
        ),
        "colsample_bytree": trial.suggest_float(
            "colsample_bytree", 0.65, 1.0
        )
    }

    print(f"Starting trial {trial.number}", hp)

    for k in hp:
        assert estimator.hasParam(k), k

    trial_estimator = estimator.copy({
        estimator.getParam(k): v
        for k, v in hp.items()
    })

    with mlflow.start_run(
        run_name=f"xgb_optuna_sample25_3m_trial_{trial.number}",
        nested=mlflow.active_run() is not None
    ) as run:

        trial.set_user_attr("run_id", run.info.run_id)

        mlflow.log_params(hp)

        mlflow.log_params({
            "horizon_months": 3,
            "class_weighting": "balanced",
            "training_fraction": TRAIN_FRACTION,
            "validation_fraction": 1.0,
            "training_rows": sample_total,
            "validation_rows": validation_total,
            "tuning_objective": "max_f2",
            "sample_seed": SEED
        })

        model = trial_estimator.fit(sample_train)

        scored = model.transform(opt_validation).select(
            "label",
            vector_to_array("probability")[1].alias("p")
        ).persist(StorageLevel.DISK_ONLY)

        try:

            rows = Bucketizer(
                splits=threshold_grid.tolist() + [float("inf")],
                inputCol="p",
                outputCol="bucket"
            ).transform(scored).groupBy(
                "bucket", "label"
            ).count().collect()

            counts = np.zeros((len(threshold_grid), 2))

            for r in rows:
                counts[int(r.bucket), int(r.label)] = r["count"]

            assert counts.sum() == validation_total

            cumulative = counts[::-1].cumsum(axis=0)[::-1]

            tp = cumulative[:, 1]
            fp = cumulative[:, 0]

            fn = tp[0] - tp
            tn = fp[0] - fp

            precision = tp / np.maximum(tp + fp, 1)
            recall = tp / np.maximum(tp + fn, 1)

            f1 = 2 * tp / np.maximum(2*tp + fn + fp, 1)
            f2 = 5 * tp / np.maximum(5*tp + 4*fn + fp, 1)

            idx = int(np.argmax(f2))
            score = float(f2[idx])

            evaluator = BinaryClassificationEvaluator(
                labelCol="label",
                rawPredictionCol="p"
            )

            pr_auc = evaluator.evaluate(
                scored,
                {evaluator.metricName: "areaUnderPR"}
            )

            roc_auc = evaluator.evaluate(
                scored,
                {evaluator.metricName: "areaUnderROC"}
            )

            metrics = {
                "threshold": float(threshold_grid[idx]),
                "precision": float(precision[idx]),
                "recall": float(recall[idx]),
                "f1": float(f1[idx]),
                "f2": score,
                "pr_auc": float(pr_auc),
                "roc_auc": float(roc_auc),
                "tp": int(tp[idx]),
                "fp": int(fp[idx]),
                "fn": int(fn[idx]),
                "tn": int(tn[idx]),
                "predicted_churn": int(tp[idx] + fp[idx])
            }

            mlflow.log_metrics(metrics)

            for k, v in metrics.items():
                trial.set_user_attr(k, v)

            if score > sample_best["score"]:
                sample_best.update({
                    "score": score,
                    "model": model,
                    "params": hp,
                    "metrics": metrics
                })

            print("Trial completed:", metrics)

            return score

        finally:
            scored.unpersist()

# ==================================================
# 5. Execute automated fine-tuning
# ==================================================

study_sample = optuna.create_study(
    direction="maximize",
    sampler=optuna.samplers.TPESampler(
        seed=99,
        n_startup_trials=3
    )
)

try:

    study_sample.optimize(
        sample_objective,
        n_trials=N_TRIALS,
        n_jobs=1,
        gc_after_trial=True
    )

    # ==================================================
    # 6. Final results
    # ==================================================

    print("OPTUNA FINE-TUNING COMPLETED")
    print("Best parameters:", study_sample.best_params)
    print("Best metrics:", sample_best["metrics"])

finally:

    display(
        study_sample.trials_dataframe().sort_values(
            "value", ascending=False
        )
    )

    sample_train.unpersist()
