Complete persistence integration gaps.

Wire FULL_DRY_RUN into batch execution with
persistence_mode=DRY_RUN and writes disabled.

Generate independent expected eligible account/date
keys from the same pinned feature snapshot before
sampling. Validate full-population coverage using
counts, null/duplicate checks and bidirectional
anti-joins against scored and candidate output keys.

Do not infer full population solely from execution mode.

Verify the persistence feature_delta_version matches
the version actually read by the scoring loader.

Allow read-only insert/update planning for provisional
candidate output, clearly labelled non-authorized.

APPLY must require fully validated, approved output
and all existing authorization gates.
Capture actual MERGE operation counts when authorized
APPLY is eventually executed.

Never create or modify tables in DRY_RUN.
Preserve snapshot selection, destination allowlist,
legacy behaviour and reserved QA safeguards.

Implement minimal changes. Do not execute writes.
Verify function signatures and run syntax checks.
