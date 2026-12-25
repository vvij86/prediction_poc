# CELL 53
# Display significant feature drift only

print("=== FEATURES WITH DRIFT ALERTS ===")

flagged_features = numeric_drift_df[
    numeric_drift_df["alert_count"] > 0
]

print(

    flagged_features.to_string(
        index=False
    )
)

print("\nTotal flagged features:", len(flagged_features))
