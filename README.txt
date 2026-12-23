Extend the existing multi-horizon tree model training framework in "ml_mscs_mrt_multi_horizon_tree_models.py" to support native PySpark Gradient Boosted Trees ("GBTClassifier").

Follow ".github/copilot-instructions.md".

Implementation requirements:

- Add "gbt" as a supported algorithm alongside "random_forest" and "xgboost".
- Use "pyspark.ml.classification.GBTClassifier" for distributed Spark training.
- Reuse the existing temporal splits, feature selection, preprocessing, class weighting, evaluation metrics, MLflow logging, model persistence and reload verification.
- Support all existing prediction horizons: 1M, 2M and 3M.
- Support both unweighted and balanced class configurations using the existing class-weighting mechanism and GBT's "weightCol".
- Preserve the existing Random Forest, XGBoost, Logistic Regression and CatBoost implementations.

Initial GBT hyperparameters:

- "maxIter=20"
- "maxDepth=4"
- "maxBins=64"
- "stepSize=0.1"
- "minInstancesPerNode=100"
- "subsamplingRate=0.8"
- "seed=42"

Keep these parameters configurable and ensure "maxBins" is compatible with the existing categorical preprocessing.

Runtime requirements:

- Databricks ML Runtime 18.x
- PySpark 4.1.0
- Python 3.12.3
- MLflow 3.8.1
- Current DEV cluster with one worker

Verify GBT estimator and fitted-model API compatibility, particularly model metadata extraction, feature importance, tree count, MLflow logging and persistence.

Do not use Pandas conversion, local Python training, additional libraries or special cluster configuration.

Make only the minimum necessary changes. Perform syntax and static validation only. Do not install dependencies, execute local training or restart the cluster.

Provide individual, copy-paste-ready Databricks notebook cells for:

1. GBT runtime precheck.
2. 3M unweighted smoke test.
3. 3M balanced smoke test.
4. Full-volume unweighted training for 3M, 2M and 1M.
5. Full-volume balanced training for 3M, 2M and 1M.

Full-volume training must only be executed after successful smoke tests and sufficient cluster resources are confirmed.

Update the existing "MULTI_HORIZON_TREE_TRAINING.md" runbook with the GBT execution steps.

Summarize the modified files and confirm that existing algorithm implementations remain unaffected.
