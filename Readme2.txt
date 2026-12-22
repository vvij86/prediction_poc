Hi,

As part of the ongoing ML model evaluation for the Member Retention Analytics project, we have successfully completed preliminary Random Forest training across all three prediction horizons and CatBoost synthetic data smoke testing.

Currently, CatBoost is installed at the notebook level and requires reinstallation whenever the cluster session is recreated. We also need the compatible CatBoost Spark library to evaluate distributed model training.

Additionally, we have previously encountered dependency-related issues involving dbt-databricks and performed notebook-level dependency remediation involving Databricks SDK, Pydantic and Protobuf.

I propose raising a separate platform request for the following:

- Persistent installation of CatBoost and CatBoost Spark libraries.
- Validation and resolution of existing dependency conflicts.
- Ensuring a stable and reproducible ML environment across cluster restarts.

This request is separate from the existing DEV ML cluster capacity upgrade request and does not involve an additional infrastructure capacity increase.

Kindly provide your approval to proceed with the platform request.

Thanks,




=========

Please install the required machine learning libraries and validate the existing dependencies on the DEV Databricks ML cluster for the Member Retention Analytics project.

Current runtime configuration:

- Databricks Runtime: 18 LTS ML (CPU)
- Apache Spark: 4.1.0
- PySpark: 4.1.0
- Scala: 2.13
- Python: 3.12.3
- MLflow: 3.8.1
- XGBoost: 3.1.1

Requested configuration:

1. Persistent ML library installation

Please install the following libraries at the cluster level.

Library source – PyPI:

catboost==1.2.10

Library source – Maven:

ai.catboost:catboost-spark_4.1_2.13:1.2.10

Please validate compatibility with the current Databricks ML runtime before installation and ensure the libraries remain available after cluster termination and restart.

2. Existing dependency conflict resolution

During previous ML runtime troubleshooting, the following dependency versions were used at the notebook level:

- databricks-sdk==0.67.0
- pydantic==2.10.6
- protobuf==5.29.4

The following command was previously executed as part of notebook-level dependency troubleshooting:

%pip install --no-deps databricks-sdk==0.67.0 pydantic==2.10.6 protobuf==5.29.4

Additionally, dependency conflict warnings involving dbt-databricks 1.9.0 were observed during earlier ML runtime compatibility checks.

Please investigate and resolve any confirmed dependency conflicts and configure compatible dependency versions persistently wherever required.

Please execute the following command in the relevant cluster Python environment before and after applying the library and dependency changes:

pip check

Ensure compatibility across the following libraries and dependencies:

- Databricks SDK
- Pydantic
- Protobuf
- dbt-databricks, if installed
- MLflow
- PySpark
- XGBoost
- CatBoost
- CatBoost Spark

Please avoid unnecessary upgrades or downgrades of existing working libraries. The previously executed --no-deps command is provided for troubleshooting reference only and should not be applied without validating dependency compatibility.

3. Post-installation validation

Please ensure the following imports execute successfully in a notebook attached to the cluster:

import catboost
import catboost_spark
import xgboost
import mlflow
import pyspark

Please confirm the final installed library versions and the dependency validation results.

Business justification:

The Member Retention Analytics project requires evaluation of multiple machine learning algorithms, including Logistic Regression, Random Forest, XGBoost and CatBoost, using historical account-snapshot datasets of approximately 10 million combined training and validation records.

CatBoost 1.2.10 has been successfully installed at the notebook level. Synthetic data model training, scoring, model serialization and reload verification have also been completed successfully on the existing DEV ML cluster.

However, notebook-scoped library installations require reinstallation whenever the cluster session is recreated. A compatible CatBoost Spark library is also required to evaluate distributed full-volume model training.

Persistent library installation and dependency conflict resolution are required to establish a stable and reproducible ML environment, avoid repeated manual installations and minimize dependency-related execution failures.

Additional instructions:

- Retain the existing cluster policy, Databricks runtime, infrastructure configuration, init scripts, access permissions and working libraries.
- Resolve any confirmed dependency conflicts without introducing breaking changes to existing ML workloads.
- Coordinate any required cluster restart with the project team.
- Confirm successful library installation and dependency validation upon completion.
- No infrastructure capacity changes are requested as part of this ticket. The existing cluster capacity upgrade is being handled through a separate platform request.

Project details:

- Project Name: Member Retention Analytics
- App Short Key: MSECDP
- Planview Code: 1013599
- Workspace ID: 3997133087712069
- Environment: DEV
- ML Cluster: mer_wealth_dev_mra_ml_shared_cluster
- Cluster ID: 1119-132005-pwrharri


