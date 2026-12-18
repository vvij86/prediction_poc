Retain the explicit Release Authority exclusion
in the rollover churn event logic.

Revert only the newly added Release Authority
condition in the AccountSummary exit exclusion logic
to preserve the existing business behaviour.

Document the identified ambiguous closure scenario
as a known edge case requiring business clarification.

Do not introduce balance-based heuristics or change
any other business rules.

Do not bypass verification gates or generate datasets.
Make minimal changes only.
