from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

candidates = [
    (
        "xgb_optuna_sample25_candidate",
        sample_best["model"],
        study_sample.best_trial.user_attrs["run_id"],
        0.25,
        float(sample_best["metrics"]["threshold"])
    ),
    (
        "xgb_optuna_full_candidate",
        full_refit_model,
        refit_run_id,
        1.0,
        float(full_threshold_results.loc[
            full_threshold_results["f2"].idxmax(),
            "threshold"
        ])
    )
]

check_data = validation.limit(100).persist(
    StorageLevel.MEMORY_AND_DISK
)

check_count = check_data.count()
assert check_count > 0

saved_candidates = {}

try:

    for name, model, run_id, fraction, threshold in candidates:

        print("Saving:", name)

        pipeline = PipelineModel(
            stages=[*opt_preprocessor.stages, model]
        )

        with mlflow.start_run(run_id=run_id):

            info = mlflow.spark.log_model(
                pipeline,
                artifact_path=name
            )

            saved_candidates[name] = info.model_uri

            mlflow.log_dict(
                {
                    "training_fraction": fraction,
                    "horizon_months": 3,
                    "validation_best_f2_threshold": threshold,
                    "feature_columns": used,
                    "table_versions": versions,
                    "status": "candidate_only"
                },
                "candidate_metadata.json"
            )

            mlflow.set_tag(
                "candidate_model_uri", info.model_uri
            )

            restored = mlflow.spark.load_model(
                info.model_uri
            )

            p1 = pipeline.transform(check_data).select(
                *keys,
                vector_to_array("probability")[1].alias("p1")
            )

            p2 = restored.transform(check_data).select(
                *keys,
                vector_to_array("probability")[1].alias("p2")
            )

            comparison = p1.join(p2, keys).agg(
                F.count("*").alias("rows"),
                F.max(
                    F.abs(F.col("p1") - F.col("p2"))
                ).alias("max_difference")
            ).first()

            assert comparison["rows"] == check_count
            assert comparison["max_difference"] <= 1e-6

            mlflow.set_tag("reload_verified", "true")

            print("SAVED AND VERIFIED:", name)
            print("Model URI:", info.model_uri)

finally:
    check_data.unpersist()

print("SAVED CANDIDATES:", saved_candidates)
