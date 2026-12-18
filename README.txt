Add an explicit Release Authority exclusion as a
defensive safeguard in the existing churn event logic.

Use case-insensitive, whitespace-trimmed matching
on paymentDescription.

Ensure this payment cannot qualify as churn or
suppress another legitimate churn event.

Preserve all existing business rules and approved
ATO exceptions (inlb/tvol).

Apply consistently across all three outcome horizons.

Provide a focused validation for the exclusion.
Do not bypass verification gates, regenerate features,
or execute full ground truth generation.

Make minimal code changes only.
