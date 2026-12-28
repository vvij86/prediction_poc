Implement AUTO and MANUAL snapshot selection in
the existing BatchConfig and batch execution CLI.

AUTO:
Calculate previous calendar month-end using a
configurable business timezone.
Validate the exact feature snapshot is ready.
Resolve and record its verified Delta version.
Fail clearly if readiness or version cannot be
established. Never silently use an older snapshot.

MANUAL:
Accept explicit scoring_date and feature_delta_version
for historical scoring, reproducibility and reruns.

Preserve backward compatibility with current DEV:
scoring_date=2025-10-31, feature_delta_version=31.

Support job parameters for snapshot mode and dates.
Derive monthkey from the resolved snapshot date.

Test month-end, year-boundary and leap-year handling.

Preserve model, SHAP, output assembly, destination
allowlist and persistence blockers.
No new files or database writes.
Run syntax checks.
