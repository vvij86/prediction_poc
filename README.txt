Update the existing "MRT_Feature_Inventory.xlsx" to make it simple and easy to understand for QA and business users.

Retain only one worksheet named "Feature List" with the following six columns:

1. S.No
2. Feature Name
3. Feature Category
4. Description
5. Source Table(s)
6. Lookback Period

Requirements:

- Retain all existing features without adding, removing or renaming any feature.
- Rewrite the descriptions in simple, layman's language that non-technical users can easily understand.
- Incorporate essential calculation logic and relevant business conditions into the Description column. No separate Calculation Logic column is required.
- Use short source table names without Databricks catalog and schema prefixes.
- Clearly mention the applicable lookback period, such as As of Snapshot Date, Last 30 Days, Last 90 Days or Last 12 Months.
- Keep descriptions concise, meaningful and consistent with the actual implementation.
- Remove all other columns and the Category Summary and Feature Exclusions worksheets.
- Apply professional formatting with a header row, filters, frozen headers, appropriate column widths and readable row heights.
- Ensure text is properly wrapped without overlapping or unnecessary blank space.
- Do not include technical jargon, Python code or SQL expressions.
- Do not modify any existing Python, SQL, configuration or notebook files.
- Do not install dependencies or execute any Databricks jobs.

Update the existing Excel file in the same location. Do not create another Excel file.

After completing the update, confirm the total feature count, worksheet count and column count.
