Implement PySpark GBTClassifier as an additional
algorithm in our existing multi-horizon model
training framework.

Current environment:
- Databricks Runtime 18 LTS ML
- Spark/PySpark 4.1.0
- Python 3.12.3
- MLflow 3.8.1
- Approximately 8.3 million training records
- Approximately 1.75 million validation records
- 92 candidate features

Requirements:

1. Extend ml_mscs_mrt_multi_horizon_tree_models.py
   to support algorithm="gbt" using native PySpark
   GBTClassifier.

2. Reuse existing dataset preparation, temporal
   splits, feature selection, preprocessing,
   categorical encoding and leakage safeguards.

3. Support 1M, 2M and 3M prediction horizons,
   with unweighted and balanced class weighting
   using weightCol where applicable.

4. Use conservative initial model parameters:
   maxIter=30
   maxDepth=5
   stepSize=0.1
   maxBins=32
   subsamplingRate=0.8
   seed=42

   Verify feature cardinality and adjust maxBins
   if required by the existing preprocessing.

5. Keep hyperparameters configurable for future
   tuning.

6. Use native distributed Spark training.
   Do not collect full datasets into Pandas or
   driver-side Python memory.

7. Reuse existing evaluation metrics, classification
   threshold logic, feature importance, execution
   timings, MLflow logging and model reload/inference
   verification.

8. Verify estimator and fitted-model API compatibility
   with PySpark 4.1.0, particularly tree counts,
   feature importances and model metadata.

9. Preserve existing Logistic Regression,
   Random Forest, XGBoost and CatBoost behaviour.

10. Provide Databricks notebook cells for:
    - Dependency imports and runtime precheck
    - MLflow experiment setup
    - 3M unweighted smoke test
    - 3M balanced smoke test
    - Full unweighted training using a for loop
      across 1M, 2M and 3M
    - Full balanced training using a for loop
      across 1M, 2M and 3M
    - Consolidated metrics comparison

11. Follow .github/copilot-instructions.md.
    Minimize changes to existing Python files.

12. Perform syntax and static validation only.
    Do not install dependencies, execute training,
    modify cluster settings or create notebook files.

Provide executable Python notebook cells as plain
Python code, not .ipynb JSON.
