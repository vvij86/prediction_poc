comparison_3m = comparison_df[
    comparison_df["horizon_months"] == 3
].copy()

comparison_3m = comparison_3m.sort_values(
    "pr_auc",
    ascending=False
).reset_index(drop=True)

print("3-month model configurations:", len(comparison_3m))

display(comparison_3m.round(4))
