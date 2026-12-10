Please upgrade the worker configuration of the existing Databricks ML cluster for the Member Retention Analytics project.

Current configuration:

- Worker type: m5d.large (8 GB RAM, 2 vCPUs)

Requested configuration:

- Worker type: r5.xlarge (32 GB RAM, 4 vCPUs)

Business justification:

XGBoost model training on approximately 4 million records is failing with executor termination (exit code 137), likely due to insufficient worker memory. The issue persists even after clearing the cached datasets and retrying.

The increased worker memory is required to support full-volume ML model training and candidate model evaluation without reducing the training dataset.

Please retain all other existing cluster configurations, libraries and access permissions. Kindly restart the cluster in coordination with the team and confirm once the upgrade is completed.

Project Details:

- Project Name: Member Retention Analytics
- App Short Key: MSECDP
- Planview Code: 1013599
- Workspace ID: 3997133087712069
- Environment: DEV
- ML Cluster: mer_wealth_dev_mra_ml_shared_cluster

Thanks,
Vijay Vignesh
