Add a read-only diagnostic to the existing candidate
82-feature SHAP execution path.

Print:
1. Distinct primary and additional churn driver
   descriptions with aggregate occurrence counts.
2. Null primary driver count.
3. Unexpected or unapproved driver count.
4. Duplicate and missing account_id/as_of_date
   key counts against the scored population.

Validate that static, ambiguous and pending-approval
features are excluded before grouping and ranking
displayed drivers.

Do not print member records or account IDs.
Do not modify the legacy 72-feature path, model,
thresholds, output mapping or write blockers.
No new files. No database writes.
Keep changes minimal and run a syntax check.
