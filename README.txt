Fix the CatBoost runtime error in
ml_mscs_mrt_catboost.py.

The actual Databricks 3M unweighted smoke test failed
in _shared_spark_metrics() at line 402:

scored = spark.createDataFrame(rows, schema).withColumn(
    "prediction", F.lit(0.0)
)

Error:
[FIELD_STRUCT_LENGTH_MISMATCH]
Length of object (2) does not match with length
of fields (3).

Requirements:
1. Inspect the rows and schema construction and fix
   the field count and data type mismatch.
2. Verify the expected input schema of the shared
   Spark metrics functions.
3. Ensure prediction, probability, classification
   threshold and positive-class handling are correct.
4. Preserve existing ROC-AUC, PR-AUC, precision,
   recall, F1 and confusion matrix calculation logic.
5. Check subsequent model logging, reloading and
   inference verification for similar schema issues.
6. Preserve all existing memory safeguards, sampling,
   temporal splits, feature selection and class
   weighting logic.
7. Make only the necessary CatBoost-specific changes.
   Do not modify Logistic Regression, Random Forest
   or XGBoost implementations.
8. Follow .github/copilot-instructions.md.
9. Perform static and syntax validation only.
   Do not install dependencies or execute training.
10. Provide a minimal Databricks runtime test for
    the corrected metrics function before rerunning
    the complete smoke test.
