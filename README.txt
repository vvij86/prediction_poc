Follow the existing .github/copilot-instructions.md.

The destination mlchurnoutput_provisional_dev is an existing
DEV/QA table created and previously populated by our project.

Delta history confirms:
- Current destination version: 5
- Last MERGE: 2026-12-29
- Same batch scoring job:
  job_mscs_mrt_batch_scoring_3month_dev

All latest pre-load validations passed:
- Total accounts: 842259
- Duplicate keys: 0
- Target-only accounts: 0
- Snapshot-only accounts: 0
- Identity conflicts: 0
- Model-version conflicts: 0

All planned technical runtime validations are complete.

Review the provisional DEV evidence requirements and distinguish
actual organizational approval requirements from safeguards
introduced within our application.

Reuse existing FRS confirmations, project ownership records,
previous successful MERGE evidence and completed validation evidence
where genuinely applicable.

Check whether existing project authorization covers this DEV/QA
rerun and whether the current job identity retains write access.

Identify only any genuinely missing mandatory authorization.
Do not fabricate approvals or bypass required controls.

Prepare the existing evidence JSON for the authorized DEV rerun.

Do not introduce new requirements, repeat completed tests,
redesign the pipeline or execute database writes.

Provide the minimum remaining steps to execute APPLY immediately.
