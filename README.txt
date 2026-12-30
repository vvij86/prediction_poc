import tempfile
import os

(
    sql_stage,
    imputer_stage,
    indexer_stage,
    encoder_stage,
    assembler_stage,
    xgb_stage
) = fitted_pipeline.stages

def get_param(stage, name):
    if stage.hasParam(name):
        param = stage.getParam(name)

        if stage.isDefined(param):
            return stage.getOrDefault(param)

    return None

# Extract original fitted preprocessing configuration
preprocessing_config = {
    "sql_statement": sql_stage.getStatement(),

    "imputer_input_cols": imputer_stage.getInputCols(),
    "imputer_output_cols": imputer_stage.getOutputCols(),
    "imputer_strategy": imputer_stage.getStrategy(),
    "imputer_missing_value": imputer_stage.getMissingValue(),
    "imputer_values": (
        imputer_stage.surrogateDF.first().asDict()
    ),

    "indexer_input_cols": indexer_stage.getInputCols(),
    "indexer_output_cols": indexer_stage.getOutputCols(),
    "indexer_labels": [
        list(labels)
        for labels in indexer_stage.labelsArray
    ],
    "indexer_handle_invalid": indexer_stage.getHandleInvalid(),

    "encoder_input_cols": encoder_stage.getInputCols(),
    "encoder_output_cols": encoder_stage.getOutputCols(),
    "encoder_category_sizes": list(
        encoder_stage.categorySizes
    ),
    "encoder_drop_last": encoder_stage.getDropLast(),
    "encoder_handle_invalid": encoder_stage.getHandleInvalid(),

    "assembler_input_cols": assembler_stage.getInputCols(),
    "assembler_handle_invalid": assembler_stage.getHandleInvalid(),

    "xgb_sparse_optimization": get_param(
        xgb_stage, "enable_sparse_data_optim"
    ),
    "xgb_missing_value": get_param(
        xgb_stage, "missing"
    ),

    "threshold": scoring_contract["threshold"],
    "expected_vector_size": booster.num_features()
}

# Export the trained booster into a temporary local file
export_dir = tempfile.mkdtemp(prefix="xgb_serving_")

booster_path = os.path.join(
    export_dir,
    "xgboost_booster.ubj"
)

booster.save_model(booster_path)

# Verify exported model can be reloaded
reloaded_booster = xgboost.Booster()
reloaded_booster.load_model(booster_path)

assert (
    reloaded_booster.num_features() ==
    booster.num_features()
), "Booster feature count mismatch"

# Print validation summary
print("Imputed features:",
      len(preprocessing_config["imputer_values"]))

print("Categorical input columns:",
      preprocessing_config["indexer_input_cols"])

print("Fitted category counts:",
      [len(x) for x in preprocessing_config["indexer_labels"]])

print("Encoder category sizes:",
      preprocessing_config["encoder_category_sizes"])

print("Encoder drop last:",
      preprocessing_config["encoder_drop_last"])

print("Indexer handle invalid:",
      preprocessing_config["indexer_handle_invalid"])

print("Encoder handle invalid:",
      preprocessing_config["encoder_handle_invalid"])

print("Sparse optimization:",
      preprocessing_config["xgb_sparse_optimization"])

print("XGBoost missing value:",
      preprocessing_config["xgb_missing_value"])

print("SQL transformation preview:")
print(preprocessing_config["sql_statement"][:2000])

print("\nExpected vector size:",
      preprocessing_config["expected_vector_size"])

print("Classification threshold:",
      preprocessing_config["threshold"])

print("Exported booster reload: PASSED")

print("\nPreprocessing extraction and booster export completed")
