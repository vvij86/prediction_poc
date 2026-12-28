Separate read-only DEV output assembly from
business approval and persistence authorization.

Implement the 15-column candidate output DataFrame
using existing calculated and source-mapped values.

Allow provisional DEV schema validation without
granting business approval or write permission.

Explicitly report unverified source mappings.
Use NULL for unresolved nullable fields when needed.
Reject missing mandatory fields; do not fabricate
values or silently approve historical provenance.

Validate exact schema, order, types, row counts,
unique keys and unchanged churn scores.

Retain all business approval and persistence blockers.

Verify valid DEV destination resolution and rejection
of non-allowlisted destinations.

No new files, database writes or retraining.
Run syntax checks.
