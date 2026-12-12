Proceed with a notebook-scoped dependency fix only.

Restore the compatible Databricks SDK version 0.67.0 for our DBR 18 LTS ML runtime.

Check whether the changed pydantic, protobuf and typing_extensions versions introduce additional compatibility issues with MLflow, XGBoost and the existing fitted pipeline.

Restore only necessary dependencies to their runtime-compatible versions.

Do not uninstall or modify shared cluster libraries.
Do not restart the shared cluster.
Do not modify ml_mscs_mrt_model_scoring.py.
Do not change model or scoring configuration.

Provide the exact notebook cells for dependency correction, Python restart and a lightweight import compatibility check.

After successful compatibility checks, I will rerun Cells 10–12.

Do not execute full-population scoring.
