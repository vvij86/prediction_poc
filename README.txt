Our preliminary full-volume XGBoost training successfully completed on the same r5.xlarge 32 GB worker with num_workers=2 and the same training dataset.

Please compare ml_mscs_mrt_xgboost_model.py and ml_mscs_mrt_xgboost_tuning.py and identify why full-volume tuning fails.

Specifically check:

- Which candidate failed.
- Additional caching and memory consumption.
- Whether candidates execute sequentially.
- Whether previous fitted models and cached datasets are released before training the next candidate.
- Whether any candidates completed successfully and can be reused.
- Executor logs to confirm the actual failure reason.

Recommend minimal changes without reducing training records, changing feature semantics or modifying the cluster configuration.

Do not modify code or restart training yet.
