Follow the existing .github/copilot-instructions.md.

The integrated two-task DEV batch scoring job has
now successfully completed all of the following:

1. Standard SMOKE_TEST.
2. Standard FULL_DRY_RUN.
3. Candidate SHAP-enabled SMOKE_TEST.
4. Candidate SHAP-enabled FULL_DRY_RUN.

Latest full-population SHAP execution evidence:

Scoring date: 2025-10-31
Monthkey: 202510
Feature mode: REUSE
Feature source: LANDING
Feature Delta version: 31

Base population: 842259
Scored accounts: 842259
Distinct account keys: 842259
Predicted churners: 68346
Predicted non-churners: 773913
Classification threshold: 0.64
Prediction horizon: 3 months
Model input features: 82
Transformed feature slots: 546

SHAP output rows: 842259
Non-null primary churn drivers: 842259
Duplicate output key groups: 0
Missing output keys: 0
Extra output keys: 0
Invalid scores: 0
Unexpected primary/additional driver labels: 0
Unexpected or unapproved drivers emitted: 0

Maximum prediction difference: approximately 8.16e-08
Maximum SHAP additivity error: approximately 9.54e-06

SHAP duration: approximately 582 seconds
Task 2 total duration: approximately 887 seconds

Provisional MERGE plan:
Candidate rows: 842259
Planned inserts: 0
Planned updates: 842259
Destination exists: true
Population coverage: passed
Write performed: false

Target:
mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

The target already contains 842259 records loaded
during the previous standalone scoring execution
on 2026-12-29 for the same scoring snapshot.

Current objective:
Complete authorized automated persistence to the
existing provisional DEV output table.

Perform the following:

1. Document the completed integrated smoke, full
   scoring and full-population SHAP validation
   evidence in the existing README.

2. Inspect the earlier standalone scoring and
   persistence implementation that populated
   the existing provisional DEV output table.

3. Compare its output mappings, business rules,
   driver generation, data types, audit columns
   and write controls with the current automated
   batch scoring implementation.

4. Identify which existing reviewed mappings and
   evidence can legitimately be reused and which
   still require independent owner confirmation.

5. Investigate why persistence readiness reports
   missing snapshot evidence, snapshot_date empty,
   snapshot_monthkey null, or approved feature
   version requirements despite the upstream
   validated snapshot and successful task handoff.

   Distinguish missing approval evidence from
   genuine technical propagation defects.

6. Provide a concise blocker-resolution matrix
   with:
   - Blocker
   - Existing implementation
   - Available validation evidence
   - Additional evidence required
   - Required owner approval
   - Recommended resolution

7. Identify the minimum remaining technical work
   required before an authorized same-snapshot
   MERGE into the existing DEV provisional table.

8. Provide exact proposed configuration parameters
   for the authorized write path, identifying any
   values that cannot be supplied until approval.

Do not repeat completed scoring or SHAP tests.

Do not fabricate approval references or evidence.

Do not bypass or weaken persistence, security,
data quality or business approval gates.

Do not execute database writes, Databricks jobs,
deployments or registry changes.

Do not create additional output tables.

Do not change the trained model, classification
threshold, feature calculations or SHAP logic.

Do not enable NORMALIZED source generation.

Do not rename any files.

Apart from README documentation, report proposed
code changes before implementing them.
