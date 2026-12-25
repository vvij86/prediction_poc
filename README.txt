# CELL 57 - MODEL INPUT FEATURE INVENTORY

import time
import mlflow.spark
import pandas as pd

start_time = time.time()

# =====================================================
# 1. CONFIGURATION
# =====================================================

MODEL_URI = (
    "runs:/b9fdb8070a684c5ca0a6104297cb3fa6/"
    "rf_optuna_full_pipeline"
)

FEATURE_TABLE = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_features_v2"
)

FEATURE_VERSION = 31

# =====================================================
# 2. LOAD EXISTING MODEL
# =====================================================

print("Loading saved Random Forest pipeline...")

pipeline = mlflow.spark.load_model(MODEL_URI)

rf_model = pipeline.stages[-1]

assert type(rf_model).__name__ == \
    "RandomForestClassificationModel"

print("Pipeline loading: PASSED")
print("Pipeline stages:", len(pipeline.stages))
print("Model vector dimension:", rf_model.numFeatures)

# =====================================================
# 3. EXTRACT RAW MODEL FEATURES
# =====================================================

imputer_stage = next(
    stage for stage in pipeline.stages
    if type(stage).__name__ == "ImputerModel"
)

indexer_stage = next(
    stage for stage in pipeline.stages
    if type(stage).__name__ == "StringIndexerModel"
)

numeric_features = list(
    imputer_stage.getInputCols()
)

categorical_features = list(
    indexer_stage.getInputCols()
)

raw_features = numeric_features + categorical_features

assert len(numeric_features) == 78
assert len(categorical_features) == 4
assert len(raw_features) == 82
assert len(set(raw_features)) == 82

# =====================================================
# 4. VERIFY FEATURE TABLE SCHEMA
# =====================================================

features = (
    spark.read.format("delta")
    .option("versionAsOf", FEATURE_VERSION)
    .table(FEATURE_TABLE)
)

available_columns = set(features.columns)

missing_features = [
    feature
    for feature in raw_features
    if feature not in available_columns
]

print("\n=== SOURCE SCHEMA VERIFICATION ===")

print("Feature table version:", FEATURE_VERSION)
print("Feature table columns:", len(features.columns))
print("Missing raw model features:", missing_features)

assert not missing_features, \
    "Required raw model features are missing"

# =====================================================
# 5. DISPLAY FEATURE INVENTORY
# =====================================================

print("\n=== NUMERICAL FEATURES ===")

for i, feature in enumerate(numeric_features, 1):
    print(f"{i:02d}. {feature}")

print("\n=== CATEGORICAL FEATURES ===")

for i, feature in enumerate(categorical_features, 1):
    print(f"{i:02d}. {feature}")

feature_inventory = pd.DataFrame({
    "feature_name": raw_features,

    "feature_type": (
        ["Numerical"] * len(numeric_features) +
        ["Categorical"] * len(categorical_features)
    )
})

feature_inventory.insert(
    0,
    "sequence",
    range(1, len(feature_inventory) + 1)
)

print("\n=== COMPLETE MODEL FEATURE INVENTORY ===")

display(feature_inventory)

# =====================================================
# 6. EXECUTION SUMMARY
# =====================================================

print("\n" + "=" * 70)
print("MODEL INPUT FEATURE INVENTORY COMPLETED")
print("=" * 70)

print("Numerical features:", len(numeric_features))
print("Categorical features:", len(categorical_features))
print("Total raw model features:", len(raw_features))
print("Transformed feature dimension:", rf_model.numFeatures)
print("Missing raw model features:", len(missing_features))

print("Features excluded: 0")
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")

print(
    "Total runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)

print("=" * 70)
