print(
    "PII enabled:",
    dbutils.widgets.get("pii_validation_enabled")
)

print(
    "Expected identity:",
    dbutils.widgets.get("expected_run_as_identity")
)

print(
    "Contribution validation enabled:",
    dbutils.widgets.get("contribution_validation_enabled")
)
