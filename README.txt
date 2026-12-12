ML - Dev - Upgrade ML compute cluster in DEV environment

=====
Upgrade the DEV ML cluster compute capacity to support large-volume model training, hyperparameter tuning and SHAP-based explainability without memory-related failures.

=====
Successfully upgraded the DEV ML cluster worker configuration from m5d.large (8 GB RAM, 2 cores) to r5.xlarge (32 GB RAM, 4 cores). Model training, hyperparameter tuning and full-population scoring have been successfully executed using the upgraded cluster.

Platform ticket reference: [Insert platform ticket link]

========

ML - Dev - Generate preliminary ML output dataset for Power BI dashboard development

=======

Generate and persist preliminary ML scoring output using the trained churn prediction model, including churn probability, risk bands, primary and additional behavioural churn drivers, retention category and account FUM, aligned with the agreed STM structure for Power BI dashboard development.


========
Successfully generated the initial 1,000-record sample and subsequently extended the ML output to the full TEST population of 842,259 accounts.

Implemented configurable behavioural-only churn drivers and persisted the output in the DEV Delta table with all 15 agreed STM columns. Account-level uniqueness and output data types have been verified.

Output table:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output

Dataset is ready for preliminary Power BI dashboard development. Business sign-off is pending.
