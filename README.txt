Title: Databricks ML Cluster Setup and Access – EU UAT Environment

Project Details:

- Project Name: Member Retention Analytics
- App Short Key: MSECDP
- Plan Item Code: 101588
- Environment: UAT
- Workspace Name: Mercer Wealth Europe Test
- Workspace ID: 4478148137224694

Description:

As part of the Member Retention Analytics project, we require a dedicated Machine Learning (ML) cluster in the EU UAT Databricks workspace, similar to the existing ML cluster available in the DEV environment.

Currently, no all-purpose compute cluster is visible in the UAT workspace.

The ML cluster is required to execute our existing ML notebooks, process input data, generate churn predictions, validate the prediction results and support the QA team during UAT testing.

Required ML Cluster Configuration:

Please configure the cluster with settings equivalent to the existing DEV ML cluster.

Configuration| Required Setting
Compute Type| All-purpose Compute
Machine Learning| Enabled
Databricks Runtime| 18 LTS ML
Scala Version| 2.13
Spark Version| 4.1.0
Worker Type| r5.xlarge
Worker Memory| 32 GB per worker
Worker Cores| 4 per worker
Driver Type| m5d.xlarge
Driver Memory| 16 GB
Driver Cores| 4
Autoscaling| Enabled
Minimum Workers| 1
Maximum Workers| 2
Auto Termination| 30 minutes
Access Mode| Dedicated
Access Group| Appropriate UAT ML/Data Science group
Compute Policy| UAT equivalent of mer_wealth_MSECDP_policy

Existing DEV ML Cluster – Reference Details:

- Environment: DEV
- Workspace: UK Databricks
- Workspace ID: 3997133087712069
- Cluster Name: mer_wealth_dev_mra_ml_shared_cluster
- Compute Policy: mer_wealth_MSECDP_policy
- Access Group: mer_wealth_mscs_ds_dev

Requirements:

1. Create an ML cluster in the EU UAT workspace with the same configuration as the existing DEV ML cluster.
2. Provide the necessary cluster access and execution permissions to the ML development team.
3. Ensure the required ML libraries and dependencies are available, similar to the DEV environment.
4. Configure the appropriate UAT-specific access groups, security policies and resource tags.

This setup is required to proceed with ML notebook execution, batch scoring, prediction validation and QA testing in the UAT environment.

Please find the attached DEV ML cluster configuration screenshots for reference.
