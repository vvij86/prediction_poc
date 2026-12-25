# CELL 54 - RF Feature Importance Analysis
# Self-contained after cluster restart

import mlflow
import mlflow.spark
import pandas as pd
import re
import time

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

FLAGGED_FEATURES = [
    "days_since_last_helpline_contact",
    "recent_helpline_contact_count_30d",
    "recent_helpline_contact_count_90d"
]

# =====================================================
# 2. LOAD SAVED MODEL AND FEATURE SCHEMA
# =====================================================

print("Loading saved Random Forest pipeline...")

pipeline = mlflow.spark.load_model(MODEL_URI)

rf_model = pipeline.stages[-1]

assert type(rf_model).__name__ == \
    "RandomForestClassificationModel"

print("Pipeline loading: PASSED")
print("Pipeline stages:", len(pipeline.stages))
print("Model feature dimension:", rf_model.numFeatures)

assert rf_model.numFeatures == 546

features = (
    spark.read.format("delta")
    .option("versionAsOf", FEATURE_VERSION)
    .table(FEATURE_TABLE)
)

# =====================================================
# 3. EXTRACT FEATURE IMPORTANCE
# =====================================================

importance_values = rf_model.featureImportances.toArray()

feature_col = rf_model.getFeaturesCol()

metadata = (
    pipeline.transform(features.limit(0))
    .schema[feature_col]
    .metadata
)

attributes = metadata.get("ml_attr", {}).get("attrs", {})

feature_names = {
    item["idx"]: item["name"]
    for group in attributes.values()
    for item in group
    if "idx" in item and "name" in item
}

assert set(feature_names) == set(
    range(len(importance_values))
), "Incomplete feature metadata"

importance_df = pd.DataFrame({
    "feature": [
        feature_names[i]
        for i in range(len(importance_values))
    ],
    "importance_pct": importance_values * 100
})

importance_df = importance_df.sort_values(
    "importance_pct",
    ascending=False
)

print("\n=== TOP 20 MODEL FEATURE COMPONENTS ===")

print(
    importance_df.head(20)
    .round(6)
    .to_string(index=False)
)

# =====================================================
# 4. HELPLINE FEATURE IMPORTANCE
# =====================================================

helpline_importance = importance_df[
    importance_df["feature"].str.contains(
        "helpline",
        case=False,
        regex=False
    )
]

print("\n=== HELPLINE FEATURE IMPORTANCE ===")

print(
    helpline_importance.round(6)
    .to_string(index=False)
)

print(
    "\nTotal named helpline importance (%):",
    round(helpline_importance["importance_pct"].sum(), 6)
)

# =====================================================
# 5. THREE DRIFTED FEATURES
# =====================================================

print("\n=== DRIFTED FEATURE IMPORTANCE ===")

for raw_feature in FLAGGED_FEATURES:

    pattern = (
        r"(?:^|_)"
        + re.escape(raw_feature)
        + r"(?:_|$)"
    )

    matched = importance_df[
        importance_df["feature"].str.contains(
            pattern,
            regex=True
        )
    ]

    print("\nFeature:", raw_feature)
    print("Matched components:", len(matched))

    if not matched.empty:
        print(
            "Combined importance (%):",
            round(matched["importance_pct"].sum(), 6)
        )
    else:
        print("Feature mapping requires verification")

# =====================================================
# 6. EXECUTION SUMMARY
# =====================================================

print("\n" + "=" * 70)
print("FEATURE IMPORTANCE ANALYSIS COMPLETED")
print("=" * 70)

print("Feature table version:", FEATURE_VERSION)
print("Model feature dimension:", rf_model.numFeatures)
print("Mapped feature components:", len(feature_names))

print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")

print(
    "Total runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)

print("=" * 70)
