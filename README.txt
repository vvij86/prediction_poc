cfg = ScoringConfig(
    mlflow_experiment_name=None,
    explicit_mlflow_run_id="c8ffff15b62a42f18136e20f402de2ff",
    explicit_pipeline_model_uri="runs:/c8ffff15b62a42f18136e20f402de2ff/pipeline_model",
    selected_model_version="prelim_recall_focus_deeper_ensemble_v1",
    sample_size=1000,
    shap_enabled_for_sample=True,
    shap_enabled_for_full_population=False,
)

runtime = scoring._collect_runtime_compatibility(spark)
print(runtime)
