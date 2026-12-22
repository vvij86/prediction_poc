Reduce the current implementation scope and prioritize a minimal working CatBoost integration.

Reuse the code already implemented wherever appropriate. Review the existing changes and remove unnecessary complexity.

For this phase, focus only on:

1. Integrate local Python CatBoost into the existing multi-horizon training framework.
2. Reuse existing temporal splits, feature selection, class weighting, evaluation metrics and MLflow logging.
3. Support unweighted and balanced configurations.
4. Implement bounded smoke testing and actual-data sample-based training.
5. Prevent full-volume driver-side data collection.
6. Verify MLflow model persistence and reload functionality.
7. Preserve existing Logistic Regression, Random Forest and XGBoost implementations.

Recheck the CatBoost Spark compatibility finding. The current official CatBoost documentation lists Spark 3.2–4.1 support and identifies Spark 3.0–3.5 as the older CatBoost 1.2.8 support range.

Reference:
https://catboost.ai/docs/en/concepts/spark-installation

The distributed CatBoost backend does not need to be fully implemented in this phase. Keep it modular for future integration after runtime compatibility validation.

Do not introduce excessive abstractions, extensive documentation, additional monitoring frameworks or unrelated refactoring.

Do not install local dependencies or execute local training tests. Perform syntax and static checks only.

Provide the following executable Databricks cells:

- CatBoost runtime precheck
- 3M unweighted smoke test
- 3M balanced smoke test
- 3M sample-based unweighted actual-data training
- 3M sample-based balanced actual-data training

Use the existing configuration interfaces wherever possible.

Follow ".github/copilot-instructions.md".

Complete this reduced scope and provide a concise implementation summary, modified file list and exact Databricks execution cells.
