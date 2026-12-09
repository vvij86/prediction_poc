Generate a read-only Databricks SQL query using the existing table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_model_evaluation_results

Inspect the actual table schema and generate a consolidated model comparison report.

Display evaluation criteria as rows and the following models as columns:

- Logistic Regression
- Decision Tree
- Random Forest
- XGBoost
- LightGBM

Include dataset volumes, snapshot counts, split ratios, available features, included features count, excluded features count, training time in minutes, validation time in minutes, total execution time in minutes, all model performance metrics, hyperparameter tuning status and MLflow run ID.

Round numerical values to two decimal places where appropriate. Display percentage metrics in percentage format.

Select the latest successful experiment for each model and include its run ID. Flag differences in datasets or feature configurations.

Display models that have not yet been trained as Not Run.

Do not modify any tables or retrain any model. Provide the SQL query only.
