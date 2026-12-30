Hi Team,

As part of the Member Retention Analytics project, we require access to the Databricks secret scope to implement and validate PII decryption in our automated ML feature engineering pipeline.

Currently, we are encountering a "PERMISSION_DENIED" error due to missing "secrets-scopes.secrets/get" permission.

Access Required:

- Secret Scope: mer_dev_wealth_mscs_scope
- Permission: READ
- Databricks Group: mer_wealth_mscs_ds_dev

Project Details:

- Project Name: Member Retention Analytics
- App Short Key: MSECDP
- Planview Code: 1013599
- Workspace: Mercer Wealth Europe DEV (EU/UK)
- Workspace ID: 3997133087712069
- Environment: DEV

Business Justification:

This access is required to securely retrieve the decryption secret and validate the PII decryption functionality as part of the automated ML feature engineering and batch scoring process.

Kindly grant the required READ permission to the above group, subject to applicable security approvals.

Thanks,
Vijay Vignesh
