Follow ".github/copilot-instructions.md".

A PII review has identified the following source attributes. Business and platform teams need confirmation whether these attributes are used in our Member Retention Analytics feature engineering.

Review the existing Python feature engineering modules, source mappings, base population, ground truth and model input feature selection logic.

Check the following table and column combinations:

1. msccs_mrt_account_money_inflow — inflowSourceDescription
2. msccs_mrt_account_summary — dateOfBirth
3. msccs_mrt_account_summary — postcode
4. msccs_mrt_account_summary — suburb
5. msccs_mrt_account_summary — gender
6. msccs_mrt_account_summary — emailReturnedFlag
7. msccs_mrt_third_party_authority — ABN
8. msccs_mrt_account_rollover_payment — rolloverCode

For each attribute, provide a concise table containing:

- Source table and column.
- Used in feature engineering: Yes or No.
- Direct or indirect usage.
- Derived feature names.
- Whether used for filtering, joining or business rules.
- Whether the raw attribute is persisted in the historical feature or ground truth dataset.
- Whether the derived feature is included in the current ML model.
- Impact if the source column is removed or masked.
- Supporting Python file name and line number.
- Recommendation: Retain, Mask, Derive upstream or Remove.

Check actual code dependencies, including aliases and indirect references. Do not assume that a column is unused simply because it is absent from the final feature list.

Distinguish mandatory source dependencies from optional columns.

Do not display actual PII values.

Do not modify any code, execute pipelines or regenerate datasets.

Provide a short business-friendly summary suitable for replying to Sai in Teams.
