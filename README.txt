Hi Sai, please find the updated progress and plan.

✅ 21 Dec – Mon: Dataset splitting, Logistic Regression training and evaluation completed for all six configurations (1M, 2M and 3M – weighted and unweighted).

✅ 22 Dec – Tue:

- Random Forest – Training and evaluation completed for all six configurations.
- XGBoost and CatBoost – Initial smoke testing completed.
- ML cluster upgrade request raised with the platform team.

✅ 23 Dec – Wed:

- DEV ML cluster configuration upgrade completed.
- XGBoost – Full-volume training and evaluation completed for all six configurations.
- CatBoost – Smoke testing completed successfully. Full-volume training deferred due to memory limitations and distributed library requirements.
- LightGBM – Deferred due to additional library installation and runtime compatibility requirements.
- GBTClassifier – Implemented as an alternative and completed training and evaluation for all six configurations.
- All completed model experiments and evaluation metrics are logged in MLflow.

🔄 24 Dec – Thu: Consolidated model comparison, threshold optimisation, model selection, refitting, DEV testing and MLflow model registration.

🔲 25 Dec – Fri: Batch scoring, churn driver identification, persistent output tables and job creation.

🔲 28 Dec – Mon: Final integration validation, documentation, any required fixes and development closure.

We are approximately one day behind the initial plan due to earlier cluster resource limitations. The cluster upgrade is now completed, and I am targeting development closure by 28 Dec, subject to successful validation.
