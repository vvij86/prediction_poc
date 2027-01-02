Follow the existing .github/copilot-instructions.md.

Perform a strictly targeted investigation of contribution
feature parity differences between LANDING and NORMALIZED
sources in the MRT project.

Context:
- DEV environment.
- Snapshot date: 2025-10-31.
- LANDING and NORMALIZED eligible base population:
  842259 accounts each, with zero account context differences
  in the previous full validation.
- Existing LANDING smoke test and full dry run passed.
- NORMALIZED PII decryption execution passed in FULL mode
  using Sai's existing PII framework.
- Before and after decryption:
  Total rows: 18417692
  Null values: 962175
  Empty values: 0
- Non-target column multiset preservation passed.
- Plaintext record-level correctness remains NOT_VERIFIED.
- Contribution validation compared 22 features.
- Several count, activity and cessation features have
  zero mismatches.
- Amount and percentage-based features have significant
  mismatch counts.

Observed examples:
- employer_sg_amount_12m: 122789
- employer_sg_change_pct_12m: 152437
- employer_sg_amount_90d: 30355
- recent_contribution_amount_90d: 30622
- contribution_change_pct_90d: 28919
- salary_sacrifice_amount_12m: 3625
- salary_sacrifice_change_pct_12m: 5701

Objective:
Identify whether these differences are caused by numerical
precision, source data differences, classification differences,
historical coverage or comparison implementation.

Inspect:
1. ml_mscs_mrt_normalized_source_validation.py
2. ml_mscs_mrt_normalized_source_validation.ipynb
3. ml_mscs_mrt_contribution_features.py
4. ml_mscs_mrt_config.py
5. Existing PII framework and relevant regression tests.

Requirements:

1. Review the existing contribution parity comparison logic.
   Determine whether numeric values are compared using exact
   equality or an existing approved numerical tolerance.

2. Inspect source amount column types, decimal precision
   and scale, and any casts performed by the existing
   contribution feature builder.

3. Add a separate read-only diagnostic section or notebook
   to quantify the contribution feature differences.

4. Report aggregate-only metrics per numeric feature:
   - Number of accounts compared
   - Missing accounts on either side
   - Exact mismatch count
   - Null mismatch count
   - Absolute difference distribution
   - Maximum and mean absolute difference
   - Difference counts above diagnostic thresholds:
     0.000001, 0.0001, 0.01, 1 and 100
   - Aggregate sums for LANDING and NORMALIZED where meaningful

   Diagnostic thresholds are not acceptance thresholds.
   Percentage features must be interpreted using their
   existing units.

5. Investigate source-level aggregate amount differences
   by applicable historical window and existing contribution
   classification categories, using the same business rules.

6. Reuse the existing contribution feature builder and
   approved PII decryption framework.

7. Do not invent record-matching keys, classification rules,
   numerical acceptance thresholds or approval references.

8. Do not display or log account identifiers, plaintext
   decrypted values, ciphertext, secrets or raw source rows.

9. Do not cache raw decrypted data or enable Spark query
   plan/debug logging.

10. Preserve the existing historical eligibility rules.
    Never use AccountSummary.reportingDate for historical
    filtering or ordering.

11. Do not modify training, feature definitions, model logic,
    scoring behavior, existing job parameters or source
    readiness gates.

12. Do not enable the temporary web source exception.
    Do not perform any table writes, registry updates,
    deployments or Databricks job executions.

13. Keep all current readiness flags unchanged.
    Do not automatically mark contribution parity or
    PII business compatibility as verified.

14. Do not rename any existing files at this stage.

15. Run relevant local regression tests and syntax checks
    without installing additional dependencies.

Deliverables:
- Findings from the existing code inspection.
- Exact files created or modified.
- A targeted read-only Databricks diagnostic procedure.
- Exact widgets and cell execution sequence.
- Aggregate output required to identify the root cause.
- Local regression test results.
- Remaining blockers and recommended next actions.

Do not claim live source parity or root cause confirmation
until the Databricks diagnostic results have been reviewed.
