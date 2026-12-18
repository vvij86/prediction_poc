Address only findings 2 and 3 from your latest code review.

1. Restore the pre-existing exclude_from_model_development control for protected tables. Ensure the new DEV ground truth table remains usable for authorized DEV development.
2. Check existing destination account_id/as_of_date keys for duplicates before MERGE persistence. Fail with a clear error if duplicates exist. Do not automatically delete existing records.

Defer finding 1 (multi-horizon target column integration with temporal splitting and model training) to the next implementation stage.

Preserve all existing churn logic, snapshot configuration, QA isolation, six-month compatibility and DEV execution functionality.

Do not introduce additional guards, tables, frameworks or unrelated refactoring.

Make minimal necessary changes. Provide a concise summary and the final DEV ground truth execution cell.

Do not execute the pipeline, install dependencies or perform unnecessary iterations.
