import optuna
import numpy as np
import mlflow

from pyspark.ml.functions import vector_to_array
from pyspark.ml.feature import Bucketizer
from pyspark.ml.evaluation import BinaryClassificationEvaluator

MIN_PRECISION = 0.60
thresholds = np.arange(201) / 200.0

opt_best = {"score": -np.inf}

# Avoid duplicate automatic MLflow logging
mlflow.autolog(disable=True)

def objective(trial):

    params = {
        "n_estimators": trial.suggest_int(
            "n_estimators", 100, 350, step=50
        ),
        "max_depth": trial.suggest_int(
            "max_depth", 4, 9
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

    print(f"Starting trial {trial.number}", params)

    for k in params:
        assert estimator.hasParam(k), k

    trial_estimator = estimator.copy({
        estimator.getParam(k): v
        for k, v in params.items()
    })

    model = trial_estimator.fit(opt_train)

    scored = model.transform(opt_validation).select(
        "label",
        vector_to_array("probability")[1].alias("p")
    ).persist(StorageLevel.DISK_ONLY)

    try:
        # Evaluate 201 thresholds without collecting
        # individual prediction records to the driver
        buckets = Bucketizer(
            splits=thresholds.tolist() + [float("inf")],
            inputCol="p",
            outputCol="bucket"
        ).transform(scored)

        rows = buckets.groupBy(
            "bucket", "label"
        ).count().collect()

        counts = np.zeros((len(thresholds), 2))

        for r in rows:
            counts[int(r.bucket), int(r.label)] = r["count"]

        assert counts.sum() == sum(
            r["count"] for r in val_counts
        )

        cumulative = counts[::-1].cumsum(axis=0)[::-1]

        tp = cumulative[:, 1]
        fp = cumulative[:, 0]
        fn = tp[0] - tp
        tn = fp[0] - fp

        precision = tp / np.maximum(tp + fp, 1)
        recall = tp / np.maximum(tp + fn, 1)
        f2 = 5 * tp / np.maximum(5*tp + 4*fn + fp, 1)

        feasible = np.where(
            (precision >= MIN_PRECISION) & (tp > 0)
        )[0]

        if len(feasible):
            idx = max(feasible, key=lambda i: (recall[i], f2[i]))
            score = float(recall[idx])
        else:
            idx = int(np.argmax(f2))
            score = float(f2[idx] - 1)

        evaluator = BinaryClassificationEvaluator(
            labelCol="label",
            rawPredictionCol="p"
        )

        pr_auc = evaluator.evaluate(
            scored, {evaluator.metricName: "areaUnderPR"}
        )

        roc_auc = evaluator.evaluate(
            scored, {evaluator.metricName: "areaUnderROC"}
        )

        metrics = {
            "threshold": float(thresholds[idx]),
            "precision": float(precision[idx]),
            "recall": float(recall[idx]),
            "f2": float(f2[idx]),
            "pr_auc": float(pr_auc),
            "roc_auc": float(roc_auc),
            "tp": int(tp[idx]),
            "fp": int(fp[idx]),
            "fn": int(fn[idx]),
            "tn": int(tn[idx]),
            "precision_target_met": int(len(feasible) > 0)
        }

        with mlflow.start_run(
            run_name=f"xgb_optuna_3m_trial_{trial.number}",
            nested=mlflow.active_run() is not None
        ) as run:
            mlflow.log_params(params)
            mlflow.log_param("horizon_months", 3)
            mlflow.log_param("class_weighting", "balanced")
            mlflow.log_param("min_precision", MIN_PRECISION)
            mlflow.log_metrics(metrics)

            trial.set_user_attr("run_id", run.info.run_id)

        for k, v in metrics.items():
            trial.set_user_attr(k, v)

        if score > opt_best["score"]:
            opt_best.update({
                "score": score,
                "model": model,
                "params": params,
                "metrics": metrics
            })

        print("Trial completed:", metrics)

        return score

    finally:
        scored.unpersist()

print("OPTUNA OBJECTIVE READY")
