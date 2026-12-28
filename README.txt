Correct merge_runtime_test_cell.py to match our
existing 15-column reference table schema.

churn_probability: DECIMAL(9,2)
current_account_fum_amount: DECIMAL(16,2)

Use the exact reference column names, order,
types and nullability.

Verify that synthetic score changes remain
different after two-decimal rounding.

Preserve all MERGE validation checks.
Do not modify any other files.
