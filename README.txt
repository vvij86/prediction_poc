Do not apply sparse optimization yet because genuine zero values are meaningful in our contribution, rollover and behavioural features.

Check whether we can resolve the memory issue by:

- Releasing cached datasets created by the failed run.
- Avoiding unnecessary dense vector conversion and caching.
- Increasing worker capacity if supported by the existing cluster.
- Using memory-efficient XGBoost settings while preserving zero-value semantics.

Keep num_workers=2 for now.

Preserve the full training dataset, existing feature selection, temporal splits and evaluation methodology.

Recommend the minimum safe changes. Do not modify code or restart training yet.
