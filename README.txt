Implement minimal execution performance improvements
in ml_mscs_mrt_baseline_model.py.

1. Specify explicit runtime-compatible pip_requirements
   for MLflow model logging after verifying the actual
   package versions and fitted pipeline dependencies.

2. Persist validation predictions before calculating
   multiple evaluation metrics, and unpersist them
   in a finally block.

3. Record model_logging_time_seconds in MLflow.

4. Preserve all existing data validations, features,
   targets, model parameters and evaluation metrics.

5. Do not refactor multi-horizon orchestration.

6. Do not modify the legacy single-horizon implementation.

7. Follow .github/copilot-instructions.md.

Perform static checks only. Do not install packages
or execute training locally.

Provide minimal Databricks verification steps.
