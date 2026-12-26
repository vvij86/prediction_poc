Final decisions:

1. Derive ambiguous features dynamically using
ambiguous_requires_confirmation=True. Do not hardcode
their names or count. Runtime reported 4; exclude all
flagged features regardless of count.

2. Confirm separate CANDIDATE_82_DRIVER_REGISTRY.
Preserve the legacy 72-feature registry unchanged.

3. Suppress registered pending/non-behavioural features
from displayed drivers. Raise on unknown/unregistered
features, incomplete slot mapping, or any ineligible
label leaking into final driver output.

4. Confirm explicit ordered mapping from fitted pipeline
metadata and preprocessing stages, validated against
the saved feature contract and booster dimension.

Return NULL if no eligible positive driver exists.
Preserve prediction parity and SHAP additivity checks.

Proceed with the minimal patch and batch integration.
Keep writes disabled. No further analysis-only summary.
Do not execute code.
