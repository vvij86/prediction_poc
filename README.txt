CatBoost 3M unweighted smoke test has completed
successfully in Databricks.

Skip further sample-based training experiments.

Review the existing ml_mscs_mrt_catboost.py
implementation and determine whether full dataset
training is currently supported.

I want to execute full CatBoost training for
1M, 2M and 3M prediction horizons, with both
unweighted and balanced class weighting.

Current environment:
- Databricks Runtime 18 ML
- Spark 4.1.0
- CatBoost 1.2.10
- Driver: 16 GB RAM, 4 cores
- Workers: 32 GB RAM, 4 cores each
- Autoscaling: 1-2 workers
- Training dataset: approximately 8.3 million rows

Provide two separate Databricks notebook cells:
1. Full unweighted training for 1M, 2M and 3M
   using a for loop.
2. Full balanced training for 1M, 2M and 3M
   using a for loop.

Use the existing implementation wherever possible.
Preserve memory safeguards and fail safely if
full dataset training is not supported.

Do not modify any Python files, install dependencies,
execute training or change cluster configuration.
Follow .github/copilot-instructions.md.
