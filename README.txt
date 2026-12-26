Decision: use option B, an explicit ordered slot-to-feature
mapping derived from the actual fitted pipeline.

The 10 additional candidate features are:

days_since_last_helpline_contact
days_since_last_investment_switch_activity
days_since_last_retirement_planning_activity
days_since_last_transfer_intent_activity
investment_switch_activity_count_12m
recent_investment_switch_activity_count_90d
recent_retirement_planning_activity_count_90d
recent_transfer_intent_activity_count_90d
retirement_planning_activity_count_12m
transfer_intent_activity_count_12m

None has a confirmed approved driver label yet.
Represent them explicitly as pending approval and
behavioural_eligible=False in the candidate registry.
No placeholder labels may appear in output.

Identify the existing 4 ambiguous features using
ambiguous_requires_confirmation and keep them ineligible.

Retain all 82 features for prediction and calculate SHAP
over all 546 slots before filtering displayed drivers.
Preserve legacy defaults, strict validation and write blockers.

Proceed with the minimal parameterised patch and batch
integration. Do not execute code or create new files.
