Databricks runtime confirmed the saved candidate has 82 raw
features and 546 fitted vector slots, with zero unmapped slots.
The existing trained tuple and driver registry contain 72
features, including 49 behavioural-eligible and 4 ambiguous.

Adapt the existing distributed SHAP helper for the 82-feature
batch candidate using validated contract and registry parameters.
Preserve the legacy 72-feature scoring path unchanged.

Reuse approved driver descriptions. Keep new or ambiguous
features ineligible until approved. Enforce complete ordered
vector mapping, booster dimension, prediction parity and
SHAP additivity checks.

Integrate with the existing batch modules. Preserve all output
blockers and disabled writes. No new dependencies, files,
retraining or Databricks execution.

Make minimal changes and provide the proposed patch.
