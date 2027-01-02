Follow the existing .github/copilot-instructions.md.

The targeted Databricks validation notebook
ml_mscs_mrt_output_mapping_validation
has completed successfully.

Actual runtime output:

PASS: Original candidate remains unchanged
PASS: Pinned source sample and table head unchanged
PASS: all read-only mapping checks; no writes or scoring performed.

Update README with this successful runtime evidence and mark the mapping safety defect as resolved.

Update the existing draft persistence evidence template with the completed technical validation results.

Identify only the remaining genuine owner review and write authorization requirements.

Provide:
1. Exact evidence file name and required Databricks location.
2. Outstanding approval fields with their expected values.
3. Final Task 1 and Task 2 JSON parameters for the authorized DEV APPLY run.
4. Read-only pre-load and post-load SQL verification queries.

Reuse all existing confirmed FRS decisions and runtime evidence.

Keep model-version replacement disabled because the latest MERGE plan reported zero model-version conflicts.

Do not make further production code changes unless a genuine defect is identified.

Do not fabricate approval references or execute any database writes.

Do not repeat completed smoke tests or full dry runs unnecessarily.
