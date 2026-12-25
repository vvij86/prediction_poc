# CELL 54 - Random Forest Feature Importance Analysis

import pandas as pd
import re

rf_model = pipeline.stages[-1]

importance_values = rf_model.featureImportances.toArray()
feature_col = rf_model.getFeaturesCol()

# Retrieve feature names from pipeline metadata
# without scoring the full dataset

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

assert set(feature_names) == set(range(len(importance_values))), \
    "Incomplete feature metadata. Inspect before proceeding."

importance_df = pd.DataFrame({
    "feature": [
        feature_names[i]
        for i in range(len(importance_values))
    ],
    "importance_pct": importance_values * 100
})

importance_df = importance_df.sort_values(
    "importance_pct", ascending=False
)

print("=== TOP 20 MODEL FEATURE COMPONENTS ===")

print(
    importance_df.head(20)
    .round(6)
    .to_string(index=False)
)

print("\n=== HELPLINE FEATURE IMPORTANCE ===")

helpline_importance = importance_df[
    importance_df["feature"].str.contains(
        "helpline", case=False, regex=False
    )
]

print(
    helpline_importance.round(6)
    .to_string(index=False)
)

print(
    "\nTotal named helpline importance (%):",
    round(helpline_importance["importance_pct"].sum(), 6)
)

print("\n=== THREE DRIFTED FEATURES ===")

for raw_feature in flagged_features["feature"]:

    pattern = r"(?:^|_)" + re.escape(raw_feature) + r"(?:_|$)"

    matched = importance_df[
        importance_df["feature"].str.contains(
            pattern, regex=True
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

print("\nModels trained: 0")
print("Tables modified: 0")
print("Models registered: 0")
