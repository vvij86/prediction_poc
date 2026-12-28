Do not repeat any completed validations or regenerate the evidence JSON.

Provide the exact Databricks cells for the following remaining steps:

1. Create only the empty DEV provisional destination table using the existing 15-column reference schema and required Delta properties. Do not insert any data.
2. Verify the destination table grants and inherited catalog/schema permissions before writing member-level data.
3. Provide the existing FULL_WRITE + APPLY execution cell, gated on the reviewed and authorized provisional evidence.
4. Provide the final post-write validation SQL.

Ensure draft evidence containing OWNER TO CONFIRM markers cannot satisfy the execution gate.

Preserve the existing BUSINESS_RELEASE safeguards. Do not retrain the model, regenerate features, repeat the full dry run, or modify unrelated code.

The objective is to complete provisional DEV persistence for the 2025-10-31 snapshot, with an expected population of 842,259 accounts.
