## Release Authority - Churn Classification Rules

- Business confirmed that Release Authority payments
  must be excluded from churn rollover events.
- Identify Release Authority using an exact match on
  LOWER(TRIM(paymentDescription)) = 'release authority'.
- Do not use broad LIKE '%release%' or LIKE '%authority%'
  filters.
- Apply this exclusion independently of the
  EXCLUDE_PAYMENT_TO_ATO configuration.
- Apply the rule consistently across 1-month, 2-month,
  3-month and existing single-horizon target generation.
- Exclude only the disqualified rollover event, not the
  entire account or other legitimate churn events.

### Existing Rules to Preserve

- Preserve the existing AccountSummary exit logic.
- Preserve approved ATO exceptions (inlb and tvol).
- Preserve internal transfer, deceased account, partial
  withdrawal and zero-amount payment rules.

### Known Edge Case

- Release Authority-driven account closures cannot be
  reliably distinguished from genuine exits using the
  currently available source fields.
- Existing account exit logic is intentionally preserved
  pending business clarification.
- Do not introduce balance-based assumptions or new
  exclusion heuristics without approval.

### Validation and Implementation Status (18-Dec-2026)

- Explicit Release Authority rollover exclusion has
  already been implemented in ml_mscs_mrt_target_labels.py.
- All 16,536 observed Release Authority payment records
  had partialWithdrawalFlag = true.
- Seven synthetic validation scenarios passed for both
  multi-horizon and single-horizon target generation.
- Changes have been accepted in Databricks and synced
  back to VS Code.
- Do not reimplement or unnecessarily modify this logic.
- Do not store actual customer identifiers, transaction
  amounts or customer-specific examples in source code,
  comments or project instruction files.
- Do not bypass verification gates or mark outstanding
  business confirmations as completed.
