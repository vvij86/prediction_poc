Follow ".github/copilot-instructions.md".

Review the current active Member Retention Analytics ML implementation, including SQL scripts, Python scripts and Databricks notebooks.

Identify all original source tables and columns used in ML processing, including dataset preparation, feature engineering, ground truth generation, training and scoring.

Generate a consolidated CSV with the following columns:

- Source Schema
- Source Table
- Source Column
- Potential PII (Yes / No / Requires Review)

Include columns used for joins, filters and intermediate processing, even if they are not directly used as model inputs.

Exclude unused columns, deprecated code and duplicate entries.

List only original source columns, not derived ML features.

PII classification is preliminary and will be validated with Saurabh's team.

Perform static code analysis only. Do not execute the pipeline or modify existing code.

Save the report as "ML_Source_Fields_PII_Assessment.csv".
