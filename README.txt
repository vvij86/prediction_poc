import time
import mlflow

best_params = study_sample.best_params.copy()

print("Selected parameters:", best_params)

refit_estimator = estimator.copy({
    estimator.getParam(k): v
    for k, v in best_params.items()
})

# Use only the columns required for training
full_refit_train = full_train.select(
    "features",
    "label",
    "class_weight"
).persist(StorageLevel.DISK_ONLY)

try:

    refit_counts = full_refit_train.groupBy(
        "label"
    ).count().collect()

    assert {
        r["label"]: r["count"] for r in refit_counts
    } == {
        r["label"]: r["count"] for r in train_counts
    }

    print("FULL TRAIN:", refit_counts)
    print("Starting full-volume XGBoost refitting")

    with mlflow.start_run(
        run_name="xgb_optuna_3m_full_refit",
        nested=mlflow.active_run() is not None
    ) as run:

        refit_run_id = run.info.run_id

        mlflow.log_params(best_params)

        mlflow.log_params({
            "horizon_months": 3,
            "training_fraction": 1.0,
            "class_weighting": "balanced",
            "tuning_method": "Optuna",
            "training_rows": sum(
                r["count"] for r in refit_counts
            )
        })

        start = time.perf_counter()

        full_refit_model = refit_estimator.fit(
            full_refit_train
        )

        elapsed = (time.perf_counter() - start) / 60

        mlflow.log_metric("training_minutes", elapsed)

        print("FULL-VOLUME REFITTING COMPLETED")
        print("Training minutes:", round(elapsed, 2))
        print("MLflow Run ID:", refit_run_id)

finally:

    full_refit_train.unpersist()
