Proceed with implementing Option A for authorized internal DEV technical validation.

Confirmed provisional destination:

mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev

Requirements:

- Implement DEV_PROVISIONAL as a separate persistence scope restricted to this exact DEV destination.
- Retain BUSINESS_RELEASE as the default scope and preserve all existing mandatory release approval gates.
- Inspect and reuse technically valid mappings from the existing Power BI sample generator.
- Record verified reusable mappings as explicitly provisional DEV mappings, not as formally approved evidence. Keep provisional evidence separate from release approvals.
- Do not fabricate values or attestations for unresolved technical mappings.
- Preserve the existing 15-column output schema, including ML Scoring Date, and enable Delta column mapping.
- Verify effective destination permissions, including inherited catalog and schema grants, before writing actual data. Ensure the provisional table is not accessible to unauthorized consumers.
- Wire the new persistence scope through the existing batch execution configuration and arguments.
- Preserve all previously validated MERGE, schema, duplicate prevention, pinned-version and historical preservation checks.
- Ensure provisional evidence cannot satisfy BUSINESS_RELEASE approval gates.
- Provide the complete Databricks execution cell and post-write validation SQL.

Apply only the minimum required changes. Do not repeat completed full-volume dry runs or synthetic tests unnecessarily. Perform only lightweight checks specific to the new persistence scope.

Do not install dependencies, retrain models or introduce unrelated refactoring.

List the modified files and exact manual execution sequence.
