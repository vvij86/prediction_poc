Review the newly generated Cell 3 and Cell 4 together.
- Make snapshot_registry_table a configurable job parameter, with no fabricated default table.
- In MANUAL mode, pass the explicit scoring date and Delta version.
- In AUTO mode, let the existing snapshot resolver determine the previous month-end date and published Delta version. Do not pass hardcoded historical values.
- Fail clearly if AUTO mode has no configured snapshot registry.
- Support a configurable smoke_limit defaulting to 1000.
- Confirm that removing Cell 15 does not remove mandatory provisional owner-review, evidence or persistence safeguards.
- Keep the default execution read-only, with writes disabled.
- Provide the corrected final Cell 4 code and any additional Cell 3 variables required.

Do not modify the existing model, execute scoring or perform database writes.
