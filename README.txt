
Hi Sai,

As discussed, XGBoost model training is failing on the existing DEV ML cluster, likely due to insufficient worker memory, even after clearing the cache and retrying.

To support full-volume model training and candidate model evaluation, I would like to request the following configuration upgrade:

- Cluster: mer_wealth_dev_mra_ml_shared_cluster
- Current worker type: m5d.large (8 GB RAM, 2 vCPUs)
- Proposed worker type: r5.xlarge (32 GB RAM, 4 vCPUs)

All other existing cluster configurations will remain unchanged.

Could you please provide your approval so that I can raise a ServiceNow ticket with the AWS Platform team?

We will assess the UAT and PROD cluster sizing requirements separately based on the DEV benchmarking results.

Thanks,
Vijay Vignesh
