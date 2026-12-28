Fix persist_output_dev_test_cell.py to resolve DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES (SQLSTATE 42K05) for the column "ML Scoring Date".

I have verified that our existing Power BI sample Delta table uses delta.columnMapping.mode = name.

Enable the same column mapping property at creation time for both synthetic reference and persistence test tables, wherever required.

Preserve all 15 column names, data types, existing validations, approval gates and cleanup logic.

Modify only persist_output_dev_test_cell.py. Do not change any other files, install dependencies or run additional tests.

Confirm the exact lines modified. I will execute the corrected cell manually in Databricks.
