Proceed with the proposed implementation, following ".github/copilot-instructions.md".

Implement the following:

- Add the explicit "provisional_development=False" parameter.
- Allow provisional mode only for a single non-QA snapshot with "persist_output=False".
- Preserve all existing verification and QA publication gates for normal execution.
- Keep unverified confirmations as False and clearly record provisional status.
- Preserve all existing churn rules, including the recently implemented Release Authority exclusion.
- Correct the stale documentation in README.md.

Important correction: For the smoke test snapshot 2025-11-30, the correct 1m, 2m and 3m outcome end dates are 2025-12-31, 2026-01-31 and 2026-02-28 respectively. The overall required source coverage date is 2026-04-30. Verify that the implementation calculates these dates correctly.

Provide the exact runnable Databricks smoke-test cell and aggregate validation checks, including source-to-output row reconciliation, null account IDs, duplicate accounts, invalid labels and monotonic target consistency.

Do not regenerate features, modify existing six-month datasets, execute full ground truth generation or train models.

Do not install local dependencies or perform unnecessary terminal operations. Make minimal necessary code changes and summarize the modified files.
