Read ".github/copilot-instructions.md" and review the existing multi-horizon ground truth implementation.

Business stakeholders are unavailable during the Christmas shutdown. Our target is to complete ML development by 28 December 2026 using available data and confirmed business rules.

Current findings:

- Release Authority rollover exclusion has been implemented and validated using seven synthetic test cases.
- Existing account exit logic is preserved due to a documented edge case.
- Updated target label Python file has been synced from Databricks to VS Code.
- Both outcome source tables contain records through April 2026 and beyond, but formal completeness confirmation is pending.
- December 2025 and January 2026 snapshots were not used in the recorded previous model experiments. Historical outcome-window overlap exists and must be documented.
- The features_v2 dataset is already generated. Do not regenerate features.

Requirements:

1. Review the existing verification gates.
2. Propose a controlled provisional development mode that records outstanding confirmations without falsely marking them as verified.
3. Keep the final validated production and QA publication gates intact.
4. Provide the exact Databricks code for a non-persistent smoke test using snapshot date 2025-11-30.
5. Provide aggregate validation results for all three target horizons.
6. Preserve all existing six-month datasets and models.
7. Do not modify existing churn rules or introduce new assumptions.
8. Do not install local dependencies or perform unnecessary terminal operations.
9. Make only minimum necessary changes.

First explain the proposed changes. Do not execute full ground truth generation or model training.
