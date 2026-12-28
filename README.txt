Apply the proposed exact-match DEV test table allowlist entry in ml_mscs_mrt_config.py:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_persistence_test

Keep all other approval controls and destination restrictions unchanged.

Ensure persist_output_dev_test_cell.py cannot write to the actual mlchurnoutput table, including during rejection tests, and aborts if its synthetic test tables already exist.

Do not introduce any additional validations, files or refactoring. Confirm once the existing test cell is ready for manual Databricks execution.
