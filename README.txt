Do not provide another recap or repeat the full-volume dry run or synthetic MERGE tests.

Inspect the existing source code and address the following:

1. List the exact approval gates that prevent APPLY mode, including the expected evidence file format.
2. Identify which output column mappings are already available and which genuinely require business clarification.
3. Create a lightweight Databricks runtime test cell that invokes the actual persist_output() function against a separate synthetic DEV test table, preserving all existing approval controls.
4. Verify whether FULL_WRITE supports end-to-end scoring and persistence.

Provide actionable results and the complete runtime test cell. If any approval or configuration prevents creating the test cell, explain exactly what is required.

Do not execute full-volume scoring, install dependencies, retrain models or write to the actual mlchurnoutput table.
