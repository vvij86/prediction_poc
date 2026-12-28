mrt_merge_validation_test



Review the latest MERGE runtime validation test failure.

All three MERGE operations are producing the correct results:

- Initial insert: 3 inserts, 0 updates.
- Same-month rerun: 0 inserts, 3 updates.
- New-month execution: 2 inserts, 0 updates.

However, the corresponding assertions are failing. The likely root cause is that Delta operationMetrics returns numeric values as strings, while the expected values are integers.

Please:

1. Verify the root cause and normalize the metric values to integers before comparison.
2. Check compatibility with the current Databricks runtime.
3. Modify only the runtime validation test code.
4. Do not modify the actual batch scoring or MERGE implementation.
5. Preserve all seven validation checks and synthetic table cleanup logic.
6. Do not bypass assertions or hardcode successful results.
7. Do not write to the actual mlchurnoutput table.
8. Do not install any local dependencies or perform unrelated refactoring.
9. Provide the corrected, complete Databricks execution cell for manual execution.

Expected final result: all_passed = True.
