Complete the identified SHAP integration issues.

Add candidate_shap_enabled=False, expected_booster_features=None
and expected_slot_count=None to BatchConfig with strict validation.

Expose the corresponding CLI arguments in batch execution
and pass them correctly into BatchConfig. When enabled,
require both expected dimensions to be 546 for this candidate
and verify against the actual fitted vector and booster.

Ensure all SHAP configuration attributes required by the new
helper exist. Remove the unused import. Do not score accounts
twice; avoid duplicate model loading where possible without
unnecessary refactoring.

Preserve legacy behaviour, existing output blockers, pinned
dependencies and disabled writes. Keep SHAP disabled by default.

Complete the edits and perform focused local syntax validation.
No Databricks execution, new files or new dependencies.
