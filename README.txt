{
  "feature_mode": "REUSE",
  "snapshot_mode": "MANUAL",
  "scoring_date": "2025-10-31",
  "feature_delta_version": "31",
  "feature_table": "mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2",
  "snapshot_registry_table": "",
  "business_timezone": "Australia/Sydney",
  "source_layer": "LANDING",
  "pii_decryption_enabled": "false",
  "feature_write_enabled": "false",
  "replace_existing_snapshot": "false",
  "feature_task_handoff_required": "true"
}








{
  "environment": "DEV",
  "execution_mode": "SMOKE_TEST",
  "snapshot_mode": "MANUAL",
  "scoring_date": "",
  "feature_delta_version": "",
  "smoke_limit": "1000",
  "snapshot_registry_table": "",
  "output_catalog": "mer_wealth_dev",
  "output_schema": "mer_wealth_mra_mlops",
  "output_table": "mlchurnoutput_provisional_dev",
  "persistence_mode": "DRY_RUN",
  "persistence_scope": "DEV_PROVISIONAL",
  "write_enabled": "false",
  "business_timezone": "Australia/Sydney",
  "source_layer": "BRONZE",
  "input_mode": "FEATURE_TABLE",
  "expected_booster_features": "546",
  "expected_slot_count": "546",
  "candidate_shap_enabled": "false",
  "feature_task_handoff_enabled": "true",
  "handoff_snapshot_status": "{{tasks.mrt_feature_preparation.values.snapshot_status}}",
  "handoff_scoring_date": "{{tasks.mrt_feature_preparation.values.scoring_date}}",
  "handoff_feature_delta_version": "{{tasks.mrt_feature_preparation.values.feature_delta_version}}",
  "handoff_feature_table": "{{tasks.mrt_feature_preparation.values.feature_table}}",
  "handoff_feature_source_layer": "{{tasks.mrt_feature_preparation.values.feature_source_layer}}",
  "handoff_eligible_account_count": "{{tasks.mrt_feature_preparation.values.eligible_account_count}}",
  "handoff_monthkey": "{{tasks.mrt_feature_preparation.values.monthkey}}",
  "handoff_run_id": "{{tasks.mrt_feature_preparation.values.run_id}}"
}
