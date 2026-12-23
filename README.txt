Generate an Excel file containing the complete feature inventory for the Member Retention Analytics project for the QA team.

Review the existing implementation across all relevant "ml_mscs_mrt_*.py" files, feature configuration, feature integration logic, and historical feature dataset generation code.

Follow ".github/copilot-instructions.md".

We expect approximately 92 features. Derive the exact feature list from the current implementation rather than assuming or hardcoding the count.

Create an Excel file named "MRT_Feature_Inventory.xlsx" with the following columns:

1. S.No
2. Feature Name – exact column name from the implementation
3. Feature Category
4. Business Description
5. Source Table(s)
6. Source Column(s)
7. Feature Calculation / Derivation Logic
8. Lookback Period (e.g., as-of date, 30 days, 90 days, 12 months)
9. Data Type
10. NULL / Default Value Handling
11. Source Python File
12. QA Validation Guidance

Group features into their applicable categories, such as:

- Account and member profile
- Contribution features
- Investment and investment switch features
- Insurance features
- Rollover and withdrawal features
- Helpline and member engagement features
- Retirement planning features
- Third-party authority features
- AccountEngagementWeb features
- Other applicable feature categories

Create the following worksheets:

Sheet 1 – Feature Inventory
Complete feature-level details with one row per feature.

Sheet 2 – Category Summary
Feature category, number of features and overall total.

Sheet 3 – Feature Exclusions
List identifier columns, target labels, technical metadata, leakage-related exclusions, and features excluded from model training, with reasons where available. Distinguish features present in the dataset from features actually selected during model training.

Important instructions:

- Use the latest implemented feature logic, including AccountEngagementWeb features.
- Preserve exact feature names and source table references.
- Do not change any existing Python, SQL, configuration or notebook files.
- Do not execute Databricks jobs, model training or database queries.
- Do not install any additional dependencies.
- Do not invent missing descriptions, source columns or calculation logic. Mark unverified information explicitly.
- If the actual feature count differs from 92, explain the discrepancy without artificially adding or removing features.
- Format the Excel sheet professionally with filters, frozen headers, wrapped text and appropriate column widths.

Save the Excel file in the local project workspace and provide its location, total feature count, and category-wise summary.
