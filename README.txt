for key in [
    "run_id",
    "metrics",
    "timings",
    "model_hyperparameters",
    "inference_verification",
    "warnings"
]:
    print(f"\n{key}:")
    pprint(xgb_3m_unweighted_smoke.get(key))
