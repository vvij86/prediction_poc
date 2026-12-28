Databricks smoke test failed with:

TypeError: assemble_reference_output() takes
3 positional arguments but 4 were given.

Inspect the actual function signature in
03_ml_mscs_mrt_batch_output.py and all its callers
in 05_ml_mscs_mrt_batch_execution.py.

Fix the argument mismatch using the correct keyword
arguments where required.

Verify all newly added function signatures against
their callers to prevent similar runtime errors.

Minimal fix only. Preserve legacy behaviour,
candidate output validation and write blockers.
No new files or database writes.
Run syntax checks.
