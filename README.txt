Review the existing churn event identification logic in
ml_mscs_mrt_target_labels.py, including the new
multi-horizon ground truth implementation.

Business has confirmed that Release Authority payments
must not be treated as churn events.

I have validated the source table
mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_rollover_payment.

The exact paymentDescription value is 'Release Authority'
with 16,536 records.

Requirements:
1. Verify whether this value is already implicitly
   excluded by the existing qualifying payment filters.
2. If not, implement an explicit case-insensitive,
   whitespace-trimmed exclusion for 'Release Authority'.
3. Ensure the exclusion applies to all three outcome
   horizons (1m, 2m and 3m).
4. Exclude only the disqualified event, not the entire
   account if another legitimate churn event exists.
5. Preserve all other existing churn rules, including
   approved ATO exceptions and internal transfer exclusions.
6. Do not exclude other payment descriptions using
   broad LIKE filters.
7. Do not bypass verification gates.
8. Do not regenerate features or execute ground truth
   generation.
9. Make only the minimum necessary code changes and
   explain the changes made.
