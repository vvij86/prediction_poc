The proposed synthetic test manually reconstructs the snapshot keys instead of calling the actual modified expected_population_keys() function.

Update the lightweight test to exercise the real modified function and pass its result to the actual snapshot-key validator. Check that all existing callers remain compatible with the changed column names.

Where possible, exercise the remaining persist_output path against synthetic data and an authorized disposable test destination using the existing test harness. Do not touch the actual output table, weaken the gates, or perform model scoring.

Provide one copy-paste Databricks test cell only. No unrelated changes.
