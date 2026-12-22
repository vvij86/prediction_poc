
Follow the existing .github/copilot-instructions.md.

PROJECT CONTEXT:
- Mercer Member Retention Analytics.
- The earlier 6M XGBoost implementation successfully
  trained on the upgraded 32 GB ML cluster.
- Preliminary ML output was shared with Power BI.
- The revised requirement supports 1M, 2M and 3M
  prediction horizons.
- All six full-volume Logistic Regression experiments
  (unweighted and balanced) completed successfully.
- Approximately 8.3 million training and 1.75 million
  validation account-snapshot records per horizon.
- Existing MLflow logging, model persistence, reload
  and prediction have been verified.

OBJECTIVE:
Implement multi-horizon model training for:
1. XGBoost
2. Random Forest
3. CatBoost

Review the existing repository and reuse the earlier
successful model implementations wherever applicable.
Do not unnecessarily implement everything from scratch.

IMPLEMENTATION REQUIREMENTS:

1. Reuse the existing feature dataset, ground truth,
   temporal split assignments and leakage-safe feature
   selection used by Logistic Regression.

2. Support 1M, 2M and 3M horizons, but prioritize
   execution of the 3M horizon initially.

3. Support both unweighted and balanced training.
   Calculate class weights using training data only.
   Avoid applying class weights twice.

4. Reuse common preprocessing and evaluation logic
   wherever appropriate. Allow algorithm-specific
   preprocessing, particularly CatBoost categorical
   feature handling.

5. Preserve temporal split assignments. Do not use
   test data for training, preprocessing, threshold
   selection or hyperparameter tuning.

6. Use scalable distributed training suitable for
   the full dataset. Do not collect the full dataset
   into Pandas or onto the driver.

7. Maintain the existing smoke_test and
   smoke_rows_per_class configuration approach.

8. Log the following in MLflow for every experiment:
   - Algorithm, horizon and class weighting
   - Training and validation class distributions
   - Training and validation row counts
   - ROC-AUC, PR-AUC, precision, recall and F1
   - Accuracy and all four confusion matrix counts
   - Classification threshold
   - Model hyperparameters
   - Execution timings
   - Selected features and input table versions
   - Dataset and split summary
   - Model artifacts and dependency metadata

9. Ensure each algorithm supports account-level
   feature contributions for future behavioural churn
   driver generation. Review existing explainability
   implementation and identify any required changes.
   Distinguish behavioural from non-behavioural drivers.
   Do not implement the final scoring pipeline yet.

10. Verify AccountEngagementWeb feature inclusion in
    the existing feature selection. Report any excluded
    features and their reasons without arbitrarily
    changing the approved feature set.

11. Retain preliminary development status and existing
    QA, outcome coverage and churn-rule warnings.

12. Do not modify the completed Logistic Regression
    experiments or existing preliminary Power BI output.

RUNTIME COMPATIBILITY:

- Reuse the previously resolved XGBoost compatibility
  fixes from the existing repository.
- Verify APIs against the Databricks ML Runtime.
- Pay particular attention to fitted model properties
  versus estimator methods, including the previous
  Random Forest getNumTrees issue.
- Verify CatBoost distributed training compatibility.
  If a dependency or cluster configuration change is
  required, report it separately before making changes.
- Smoke tests must verify training, prediction,
  evaluation, post-fit metadata, MLflow logging,
  persistence and model reload compatibility.

COPILOT EXECUTION CONSTRAINTS:

- Do not install local dependencies.
- Do not troubleshoot missing local Python or pytest
  packages.
- Skip local tests if dependencies are unavailable.
- Lightweight syntax/static checks are acceptable.
- Avoid unrelated refactoring and unnecessary iterations.
- Do not create Databricks jobs or automate pipelines.
- Do not register champion models.
- Do not perform extensive hyperparameter tuning yet.
- Do not modify dataset generation or split logic.

DELIVERABLES:

- Implement the required training functions and
  configurations with minimal code duplication.
- Preserve the existing three notebook setup cells.
- Provide exact Databricks ML Runtime notebook cells
  for dependency verification, 3M smoke tests and
  full-volume training for each algorithm.
- Provide separate execution cells for each model.
- Summarize changed files, reused components,
  assumptions and any remaining blockers.

Complete the implementation without executing
expensive full-volume training automatically.
