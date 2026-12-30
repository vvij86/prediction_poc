import mlflow

mlflow.set_registry_uri("databricks-uc")

REGISTERED_MODEL_NAME = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "ml_mscs_mrt_xgboost_3m_serving_candidate"
)

registered_model = mlflow.register_model(
    model_uri=SERVING_MODEL_URI,
    name=REGISTERED_MODEL_NAME,
    await_registration_for=300
)

REGISTERED_MODEL_VERSION = registered_model.version

print("\nModel registration result:")
print("Model name:", registered_model.name)
print("Model version:", REGISTERED_MODEL_VERSION)
print("Status:", registered_model.status)

print(
    "Registered model URI:",
    f"models:/{REGISTERED_MODEL_NAME}/"
    f"{REGISTERED_MODEL_VERSION}"
)
