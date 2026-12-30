import mlflow.pyfunc
import cloudpickle

from importlib.metadata import version
from mlflow.models import ModelSignature
from mlflow.types import Schema, ColSpec, DataType


# Define API-compatible Python model
class ChurnServingModel(mlflow.pyfunc.PythonModel):

    def __init__(self, preprocessing_function,
                 threshold, feature_schema):

        self.preprocessing_function = (
            preprocessing_function
        )
        self.threshold = threshold
        self.feature_schema = feature_schema

    def load_context(self, context):

        self.booster = xgboost.Booster()

        self.booster.load_model(
            context.artifacts["xgb_booster"]
        )

    def predict(self, context, model_input, params=None):

        # Validate nullable integer features
        for name, dtype in self.feature_schema.items():

            if dtype in ["int", "bigint"]:

                values = (
                    model_input[name]
                    .dropna()
                    .to_numpy(dtype=np.float64)
                )

                limit = (
                    2147483647
                    if dtype == "int"
                    else 2**53 - 1
                )

                minimum = (
                    -2147483648
                    if dtype == "int"
                    else -limit
                )

                if not (
                    np.isfinite(values).all()
                    and (values == np.trunc(values)).all()
                    and (values >= minimum).all()
                    and (values <= limit).all()
                ):
                    raise ValueError(
                        f"Invalid integer feature: {name}"
                    )

        feature_matrix = self.preprocessing_function(
            model_input
        )

        dmatrix = xgboost.DMatrix(
            feature_matrix,
            missing=np.nan,
            feature_names=self.booster.feature_names
        )

        probabilities = self.booster.predict(dmatrix)

        predictions = (
            probabilities >= self.threshold
        ).astype("int64")

        return pd.DataFrame({
            "churn_probability": probabilities.astype(
                "float64"
            ),
            "churn_prediction": predictions
        })


# Define all 82 input features
input_schema = Schema([
    ColSpec(
        DataType.string
        if schema_map[name] == "string"
        else DataType.double,
        name,
        required=True
    )
    for name in raw_features
])

# Define REST API output
output_schema = Schema([
    ColSpec(DataType.double, "churn_probability"),
    ColSpec(DataType.long, "churn_prediction")
])

signature = ModelSignature(
    inputs=input_schema,
    outputs=output_schema
)

# Create a completely synthetic API input example
input_example = pd.DataFrame([{
    name: (
        "__QA_EXAMPLE__"
        if schema_map[name] == "string"
        else 0.0
    )
    for name in raw_features
}])

# Pin currently working library versions
serving_requirements = [
    f"mlflow=={mlflow.__version__}",
    f"xgboost=={xgboost.__version__}",
    f"pandas=={pd.__version__}",
    f"numpy=={np.__version__}",
    f"cloudpickle=={version('cloudpickle')}"
]

# Confirm preprocessing is serializable
serialized_preprocessor = cloudpickle.dumps(
    preprocess_python
)

print("Preprocessing serialization: PASSED")
print("API input features:", len(raw_features))

# Ensure we do not accidentally modify an active run
assert mlflow.active_run() is None, (
    "An MLflow run is already active"
)

# Log a NEW serving-compatible model
with mlflow.start_run(
    run_name="XGBOOST_3M_DEV_SERVING_CANDIDATE"
) as serving_run:

    mlflow.set_tags({
        "source_run_id": RUN_ID,
        "environment": "DEV",
        "model_status": "DEV_CANDIDATE",
        "purpose": "functional_qa_rest_api",
        "prediction_horizon": "3m",
        "production_approved": "false",
        "reserved_qa_evaluated": "false",
        "probability_calibrated": "false"
    })

    mlflow.log_param(
        "classification_threshold", cfg["threshold"]
    )

    mlflow.log_param("raw_input_features", 82)
    mlflow.log_param("transformed_features", 546)

    serving_model_info = mlflow.pyfunc.log_model(
        name="xgboost_3m_serving_model",
        python_model=ChurnServingModel(
            preprocess_python,
            cfg["threshold"],
            schema_map
        ),
        artifacts={
            "xgb_booster": booster_path
        },
        signature=signature,
        input_example=input_example,
        pip_requirements=serving_requirements
    )

    SERVING_RUN_ID = serving_run.info.run_id

SERVING_MODEL_URI = serving_model_info.model_uri

print("\nServing model logged successfully")
print("Serving run ID:", SERVING_RUN_ID)
print("Serving model URI:", SERVING_MODEL_URI)
print("Model signature: AVAILABLE")
