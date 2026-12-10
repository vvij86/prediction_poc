Investigate the XGBoost distributed training failure with ExecutorLostFailure, exit code 137, SIGKILL and failed barrier ResultStage.

Check whether this is caused by executor memory pressure, data partitioning, dense feature vector conversion or insufficient worker resources.

Current training configuration:

- 4,025,872 training records
- 521 transformed feature dimensions
- 2 XGBoost workers
- 100 estimators
- Maximum depth 6

Check available cluster resources and executor logs where accessible. Recommend the minimum changes required to train successfully on the existing cluster.

Preserve the existing datasets, feature selection, temporal splits and evaluation methodology.

Do not modify code, change cluster configuration or restart training yet. Provide the diagnosis and recommended fix only.
