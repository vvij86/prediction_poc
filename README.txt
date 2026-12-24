import pandas as pd

scored = opt_best["model"].transform(
    opt_validation
).select(
    "label",
    vector_to_array("probability")[1].alias("p")
)

rows = Bucketizer(
    splits=thresholds.tolist() + [float("inf")],
    inputCol="p",
    outputCol="bucket"
).transform(scored).groupBy(
    "bucket", "label"
).count().collect()

counts = np.zeros((len(thresholds), 2))

for r in rows:
    counts[int(r.bucket), int(r.label)] = r["count"]

cumulative = counts[::-1].cumsum(axis=0)[::-1]

tp = cumulative[:, 1]
fp = cumulative[:, 0]
fn = tp[0] - tp

results = pd.DataFrame({
    "threshold": thresholds,
    "precision": tp / np.maximum(tp + fp, 1),
    "recall": tp / np.maximum(tp + fn, 1),
    "f2": 5 * tp / np.maximum(5*tp + 4*fn + fp, 1),
    "tp": tp.astype(int),
    "fp": fp.astype(int),
    "fn": fn.astype(int)
})

print("TOP 10 CONFIGURATIONS BY F2")

display(
    results.sort_values("f2", ascending=False)
    .head(10).round(4)
)

print("MAXIMUM RECALL AT DIFFERENT PRECISION LEVELS")

for p in [0.30, 0.40, 0.50, 0.60]:
    eligible = results[results["precision"] >= p]

    if not eligible.empty:
        print(f"Minimum precision: {p}")
        display(
            eligible.sort_values("recall", ascending=False)
            .head(1).round(4)
        )
