Cell 14 passed the provisional evidence checks but failed immediately during FULL_WRITE execution in Databricks with:

AttributeError: 'BatchConfig' object has no attribute 'persist_mode'

Identify and fix the root cause in ml_mscs_mrt_config.py and 05_ml_mscs_mrt_batch_execution.py.

Check the consistency of persist_mode versus persistence_mode across the CLI parser, BatchConfig, main(), run() and OutputConfig.

Ensure the --persistence-mode APPLY argument is correctly propagated end-to-end, with DRY_RUN remaining the safe default.

Check all newly introduced persistence configuration attributes for similar missing fields or naming inconsistencies in a single pass.

Preserve DEV_PROVISIONAL restrictions, evidence gates and BUSINESS_RELEASE safeguards.

Perform lightweight static and existing compatible configuration tests only. Do not install dependencies, retrain models, regenerate features, recreate tables or repeat completed validations.

Provide the minimal fix and confirm whether the existing Cell 14 can be rerun unchanged.
