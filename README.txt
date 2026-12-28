Implement Delta output persistence in the existing
batch output and execution modules.

Use the configured destination and exact reference
15-column schema.

MERGE matching key: accountID + monthkey.

Matched records: update.
Unmatched source records: insert.
Preserve all other historical snapshot months.

Validate:
- Full eligible population only; never persist smoke samples.
- Exact output schema and mandatory fields.
- Unique non-null source and target keys.
- Expected snapshot month and pinned feature version.
- Existing target records missing from the incoming
  same-month population must block the write.

Support controlled initial Delta table creation when absent.
Never use append-only or full-table overwrite.

Retain explicit destination, data provenance, approval
and persistence authorization gates.
Never persist unverified candidate output.

Keep a full-population dry-run mode with writes disabled.
Report merge validation results and insert/update counts
when persistence is eventually executed.

Preserve legacy scoring and MANUAL/AUTO snapshot logic.
No new files. Do not execute any database writes now.
Run syntax checks and verify function signatures.
