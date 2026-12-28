Remove row-count-based Delta version resolution.

AUTO mode must use a trusted published snapshot
readiness/version record, or an explicitly approved
version-selection policy.

Pin the resolved Delta version before reading data
and validate the exact requested snapshot.

If reliable readiness/version evidence is unavailable,
fail clearly and require MANUAL mode.

Never infer version from matching row counts.
Preserve existing MANUAL behaviour, Spark cache
cleanup, allowlist and all write blockers.

Keep business timezone configurable.
Minimal changes only. No database writes.
Run syntax checks.
