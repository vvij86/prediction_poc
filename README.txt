Hi Sai,

As part of the Member Retention Analytics project, we require the following additional Unity Catalog access in the Mercer Wealth Europe DEV Databricks workspace:

Read-only access:

- "mer_wealth_dev.mer_wealth_normalized"

Read and write access:

- "mer_wealth_dev.mer_wealth_normalized.mscs_mrt_fact_churnmodeloutput"

Databricks Group: mer_wealth_mscs_ds_dev

Read-only access is required for accessing the source data for ML feature engineering and validation. Read and write access to the churn model output table is required for persisting and validating the predictions generated through the automated ML batch scoring process.

Could you please approve this access request so that I can raise a ticket with the Databricks platform team?

Thanks,
Vijay Vignesh
