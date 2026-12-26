Based on your findings, provide one standalone read-only
Databricks Python diagnostic cell to compare the saved
DEV candidate MLflow feature contract against
EXACT_TRAINED_MODEL_FEATURES and FEATURE_DRIVER_REGISTRY.

Also inspect the fitted pipeline's actual vector dimension,
slot metadata and mapping to original features using a
small sample from feature Delta version 31, dated 2025-10-31.

Reuse the existing batch model loading logic.
Print only aggregate counts, mapping coverage and mismatches.
No member records, training, writes or file modifications.
Return only the Python cell.
