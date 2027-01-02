Follow the existing .github/copilot-instructions.md.

Perform a targeted investigation of contribution feature
parity mismatches between LANDING and NORMALIZED.

We have already completed extensive Databricks SQL validation.

Confirmed runtime findings:
- Snapshot date: 2025-10-31.
- Historical comparison: 2023-11-01 to 2025-10-31.
- Eligible base population: 842259 accounts in both layers.
- Both inflowAmount columns are DECIMAL(12,2).
- All 24 monthly aggregate monetary amounts match exactly.
- All required historical window monetary totals match.
- Both layers contain 10974357 non-zero transactions.
- Non-zero transaction grouping parity passed with zero
  mismatches, preserving duplicate multiplicity.
- LANDING contains 49 additional zero-amount transactions.
- PII decryption execution passed for 18417692 records.

Extended transaction grouping:
accountID, fundId, sequenceNo, inflowDateReceived,
inflowAmount.

Results:
- 10962922 one-to-one matching records.
- 5706 duplicate groups in each source.
- Zero mismatched groups or source-only keys.
- Maximum multiplicity is 3.
- This is not a globally unique approved transaction key.

The existing validation notebook compared 22 contribution
features and found numerous amount and percentage mismatches,
while several count and activity features matched.

Required investigation:

1. Inspect the existing contribution feature builder and
   validation comparison implementation.
   Identify exact equality comparisons and floating-point casts.

2. Add focused, read-only diagnostics for each numeric
   contribution feature:
   - Exact mismatch count
   - Null mismatch count
   - Mean and maximum absolute difference
   - Difference counts above 0.000001, 0.0001, 0.01, 1 and 100

   These are diagnostic thresholds, not acceptance criteria.

3. Investigate contribution classification parity using
   Sai's existing approved PII decryption framework and
   existing contribution business logic.

4. Where authorized, compare classification distributions
   within transaction groups, preserving duplicate
   multiplicity. Do not assume unique transaction keys or
   arbitrarily pair duplicate records.

5. Explain whether the available evidence indicates
   floating-point precision differences or actual
   classification/feature discrepancies.

6. Preserve all existing feature definitions, historical
   eligibility rules, training logic, scoring behavior and
   readiness gates.

7. No raw identifiers, decrypted values, ciphertext or
   secrets in outputs or logs. Aggregate results only.

8. No table writes, deduplication, registry changes,
   deployments or job configuration changes.

9. Do not rename existing files.

10. Run local regression tests and provide exact Databricks
    execution instructions for the focused diagnostics.

Do not mark source readiness, PII plaintext correctness,
or contribution business compatibility as verified
without sufficient approved evidence.

Keep the implementation minimal. Do not repeat the SQL
source validation already completed.
