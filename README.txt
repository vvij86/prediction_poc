
Continue from the current batch processing implementation.

Do not restart the implementation or create duplicate files.

Today's objective is to execute one successful Databricks
batch scoring job and save the full requested monthly
snapshot to:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput

We will use FEATURE_TABLE mode only for today's execution.

Source feature table:

mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2

Scoring as-of date:
2025-10-31

Optional Delta version:
31

Do not attempt to resolve SOURCE_REFRESH today.

Keep SOURCE_REFRESH and Silver decryption integration
safely blocked until their pending dependencies are resolved.


STEP 1: REVIEW CURRENT BLOCKERS

Read the existing MRT_BATCH_SCORING_DEV.md assessment.

Inspect the existing Power BI sample output generation
Python code again.

For each of the 15 required output columns, provide:

- Output column name.
- Existing source column.
- Existing source table.
- Existing derivation or transformation.
- Existing Python filename and function/reference.
- Whether the approved mapping is already available.
- Whether runtime verification is required.
- Whether a genuine business clarification is required.

Specifically review:

- accountID
- monthkey
- fundID
- membernumber
- fundjoindate
- model_version
- ML Scoring Date
- churn_probability
- risk_band
- primary_churn_driver
- additional_churn_drivers
- retention_category
- current_account_fum_amount
- audit_load_timestamp
- audit_run_id

Distinguish between:

A. Mapping already implemented in existing Python files.

B. Mapping available through the existing prepared
   feature table metadata.

C. Mapping requiring a confirmed Bronze source join.

D. Mapping requiring Databricks runtime schema inspection.

E. Mapping genuinely requiring business confirmation.

Do not classify all unresolved mappings as business
blockers if they can be resolved by inspecting existing
approved source code.


STEP 2: EXISTING LOGIC REUSE

Implement all output mappings that can be safely resolved
from existing approved MRT and Power BI code.

Reuse the existing Power BI sample output transformation
logic where valid.

Inspect existing:

- Risk band logic.
- Churn driver logic.
- Retention category logic.
- Monthkey derivation.
- Account metadata mappings.
- FUM mappings.
- Audit metadata conventions.

Verify whether the existing churn driver implementation
was model-specific and whether it can validly be reused
with the current XGBoost model.

Do not reuse static sample values or fabricate explanations.

Do not use current account balances as historical FUM
without validating point-in-time consistency.


STEP 3: DATABRICKS READ-ONLY PREFLIGHT

Prepare one consolidated, read-only Databricks verification
script or runnable cell that can inspect:

1. Exact existing reference output schema.

   mer_wealth_dev.mer_wealth_mra_mlops.member_retention_churn_model_output

2. Exact DECIMAL precision and scale.

3. Required feature table metadata columns.

4. Available account identifiers and fund identifiers.

5. Available member number fields.

6. Available fund join date fields.

7. Available FUM fields.

8. Scoring snapshot availability for 2025-10-31.

9. Account and snapshot key uniqueness.

10. Saved MLflow artifact names and JSON structure.

11. Feature contract and scoring contract structure.

12. Existing output monthkey format and date semantics
    where determinable.

13. Potential output MERGE key uniqueness.

14. Existing destination table availability.

Do not print customer-level personal data.

Use schema information, aggregate counts and metadata
where possible.

No model training.
No full-volume scoring.
No table creation.
No table modifications.
No reserved QA dataset access.

The preflight must return a concise actionable summary
that identifies only the information still genuinely
required to complete batch output persistence.


STEP 4: COMPLETE OUTPUT WORKFLOW

Complete the available output mapping implementation
in the existing batch output module.

Connect output mapping, validation and guarded Delta
persistence to the existing batch execution entry point.

Do not leave resolvable output mappings unimplemented.

Retain fail-fast behavior for genuinely unresolved
mandatory business fields.

Allow diagnostic scoring without output writes.

Do not silently bypass unresolved business rules just
to make FULL_WRITE succeed.

FULL_WRITE must be enabled only after required output
mappings and runtime validations are satisfied.


STEP 5: PRESERVE EXISTING DECISIONS

Keep all existing agreed requirements:

- Separate batch sequence starting from 01.
- No new subfolders.
- No renaming existing Python files today.
- Existing central configuration only.
- Bronze source for current development.
- FEATURE_TABLE mode.
- Same saved DEV XGBoost model.
- Three-month prediction horizon.
- Threshold 0.64.
- Exact existing 15-column Power BI output structure.
- No additional technical output columns.
- DEV output destination mlchurnoutput.
- Safe table creation only when necessary.
- Delta MERGE using validated output keys.
- No duplicate records on rerun.
- No writes to the existing Power BI sample table.
- No normalized destination writes.
- No reserved QA access.
- No model retraining.


STEP 6: DELIVERABLES

Provide:

1. Output mapping assessment for all 15 fields.
2. Existing approved mappings recovered from source code.
3. Actual Python code changes completed.
4. The consolidated Databricks read-only preflight code.
5. Only the remaining genuinely unresolved dependencies.
6. Exact instructions for completing FULL_WRITE after
   runtime confirmation.
7. Estimated execution time for the preflight.

Do not simply repeat the previous implementation summary.

Focus on resolving the current blockers and progressing
towards one successful batch job execution today.

Keep modifications within the existing batch Python files.
