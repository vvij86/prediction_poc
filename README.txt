Follow ".github/copilot-instructions.md".

Historical feature generation, six-month ground truth generation, temporal splitting and associated validations are completed successfully.

We now need to train an initial Logistic Regression baseline model and capture preliminary performance metrics for business review.

Input tables:

Ground truth:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_ground_truth_6month_snapshot_start_apr2024

Temporal split:
mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024

Dataset details:

- Training: 4,025,872 records (Apr–Aug 2024).
- Validation: 878,069 records (Mar 2025).
- Prediction horizon: 6 months.
- Account-level grain: account_id + as_of_date.
- Target: target_churn.

Review the repository and identify whether existing model training and MLflow tracking code can be reused.

Propose a minimal baseline training approach using Databricks ML Runtime and distributed processing.

Requirements:

- Use only explicitly approved model input features.
- Exclude identifiers, target columns, outcome metadata and leakage-prone columns.
- Exclude completely NULL training features, including unavailable web engagement features.
- Fit all preprocessing using training data only.
- Handle class imbalance using class weights calculated from training data.
- Capture ROC-AUC, PR-AUC, precision, recall, F1, accuracy, confusion matrix and lift at top 10%.
- Log parameters, metrics and feature lists in MLflow.
- Keep the TEST dataset untouched.
- No hyperparameter tuning or cross-validation for this preliminary baseline experiment.
- Do not register or promote the model as Champion.
- Preserve existing feature and ground truth tables.

Provide the recommended implementation approach and identify reusable files.

Do not modify code or execute any pipeline yet.
