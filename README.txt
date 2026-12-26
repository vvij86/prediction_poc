Integrate the successfully validated candidate
SHAP output into the existing batch scoring output.

Join using account_id and as_of_date.

Populate:
- primary_churn_driver
- additional_churn_drivers

Validate one-to-one key matching, unchanged row
counts, unchanged churn scores and predictions,
and zero unexpected driver labels.

Update output inspection to recognize the computed
SHAP fields and their validation evidence.
Retain all unresolved business approval and
persistence blockers.

Preserve the legacy 72-feature scoring path.
No new files. No database writes.
No model or threshold changes.
Run syntax checks.
