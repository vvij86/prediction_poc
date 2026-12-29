Proceed with preparing the same-month DEV RERUN_VALIDATION.

- Update Cell 14's pre-write empty-table check to be execution-mode-aware.
- For FULL_WRITE, preserve the existing initial-load safeguards.
- For RERUN_VALIDATION, require the existing provisional DEV table and validate its expected snapshot population, unique keys and schema before allowing MERGE.
- Preserve the same destination, snapshot date, feature Delta version, model and existing authorization evidence.
- Ensure the actual MERGE commit is identified reliably even if automatic OPTIMIZE occurs immediately after MERGE, before the destination version is captured.
- Verify logical data equality between the MERGE version and subsequent maintenance-only versions using pinned reads.
- Fail safely if transaction history is incomplete or genuine concurrent data changes are detected.
- Preserve all business release and persistence safeguards.
- Provide the complete updated Cell 14 code and exact modified files.
- Do not execute the cell, perform database writes, recreate the table or retrain the model.
