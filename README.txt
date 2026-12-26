Inspect EXACT_TRAINED_MODEL_FEATURES, FEATURE_DRIVER_REGISTRY
and the SHAP helper functions in ml_mscs_mrt_model_scoring.py.

Compare them with the new batch scoring implementation in
02_ml_mscs_mrt_batch_scoring.py and its feature contract handling.

Identify registry coverage, scored DataFrame column compatibility,
fitted vector mapping requirements and the exact minimal changes
needed to reuse the existing SHAP helper.

Preserve backward compatibility. Do not bypass validation.
Check whether collect() retrieves full rows or only aggregates.
If runtime artifact evidence is unavailable, explicitly state it.

Read-only analysis. Do not modify files or execute code.
