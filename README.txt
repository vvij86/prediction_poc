Hi Sai, the XGBoost model has been successfully registered in Unity Catalog, and the REST API endpoint has been created. However, deployment is failing with HTTP 403 while downloading MLflow from our internal Artifactory.

I tested both MLflow 3.8.1 and 3.5.1, and both downloads are denied from Databricks. Could you please confirm whether the existing Artifactory service account has the required permissions, or should I raise a Platform ticket?
