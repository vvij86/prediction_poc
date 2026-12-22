Please upgrade the compute capacity of the existing Databricks ML cluster for the Member Retention Analytics project.

Current configuration:

- Driver type: m5d.large (8 GB RAM, 2 vCPUs)
- Worker type: r5.xlarge (32 GB RAM, 4 vCPUs)
- Number of workers: 1

Requested configuration:

- Driver type: m5d.xlarge (16 GB RAM, 4 vCPUs), or equivalent approved instance type
- Worker type: r5.xlarge (32 GB RAM, 4 vCPUs per node)
- Number of workers: 2
- Total worker memory: 64 GB

Business justification:

The previous worker configuration upgrade from 8 GB to 32 GB successfully resolved the XGBoost model training issue involving approximately 4 million records.

Following the updated feature and ground truth dataset generation, the training volume has increased to approximately 8.3 million training records and 1.75 million validation records per prediction horizon.

Although both XGBoost smoke tests completed successfully, full-volume model training failed with an ExecutorLostFailure and failed barrier stage error. Cluster monitoring metrics indicate significant memory pressure during execution.

The additional compute capacity is required to support full-volume ML model training, candidate model evaluation and optimization without reducing the training dataset.

Please review the proposed configuration and suggest an alternative approved configuration if required.

Please retain all other existing cluster configurations, runtime versions, libraries and access permissions. Kindly restart the cluster in coordination with the team and confirm once the upgrade is completed.

Project Details:

- Project Name: Member Retention Analytics
- App Short Key: MSECDP
- Planview Code: 1013599
- Workspace ID: 3997133087712069
- Environment: DEV
- ML Cluster: mer_wealth_dev_mra_ml_shared_cluster
