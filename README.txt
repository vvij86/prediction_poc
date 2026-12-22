Hi Sai,

The previous DEV ML cluster worker upgrade to 32 GB successfully resolved the XGBoost training issue for approximately 4 million records.

With the updated feature and ground truth datasets, the training volume has now increased to approximately 8.3 million training records and 1.75 million validation records. Although both XGBoost smoke tests completed successfully, full-volume training failed with an executor loss error. The cluster monitoring metrics indicate potential memory constraints.

Current configuration:

- Driver: 8 GB RAM, 2 vCPUs
- Worker: 32 GB RAM, 4 vCPUs
- Number of workers: 1

Requested configuration:

- Driver: 16 GB RAM, 4 vCPUs
- Worker: 32 GB RAM, 4 vCPUs per node
- Number of workers: 2

I am also exploring code-level optimizations in parallel.

Could you please approve the proposed cluster capacity upgrade so that I can raise a request with the platform team to support the ongoing full-volume ML model training and evaluation activities?

Regards,
Vijay Vignesh
