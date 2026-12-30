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
  "replace_existing_snapshot": "false"
}





{
  "environment": "DEV",
  "execution_mode": "SMOKE_TEST",
  "snapshot_mode": "MANUAL",
  "scoring_date": "{{tasks.mrt_feature_preparation.values.scoring_date}}",
  "feature_delta_version": "{{tasks.mrt_feature_preparation.values.feature_delta_version}}",
  "input_mode": "FEATURE_TABLE",
  "source_layer": "BRONZE",
  "feature_task_handoff_enabled": "true",
  "candidate_shap_enabled": "false",
  "smoke_limit": "1000",
  "output_catalog": "mer_wealth_dev",
  "output_schema": "mer_wealth_mra_mlops",
  "output_table": "mlchurnoutput_provisional_dev",
  "persistence_mode": "DRY_RUN",
  "persistence_scope": "DEV_PROVISIONAL",
  "write_enabled": "false",
  "business_timezone": "Australia/Sydney"
}




