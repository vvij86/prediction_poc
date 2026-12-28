# CELL 8 - IDENTIFY SCORING INPUT TABLE

import importlib

config = importlib.import_module("ml_mscs_mrt_config")

cfg = config.BatchConfig(
    scoring_date="2025-10-31",
    feature_delta_version=31,
    input_mode="FEATURE_TABLE",
    source_layer="BRONZE"
)

print("=== SCORING INPUT CONFIGURATION ===")

for name in sorted(dir(cfg)):
    if name.startswith("_"):
        continue

    if any(keyword in name.lower() for keyword in [
        "feature_table",
        "feature_delta",
        "scoring_date",
        "source_layer",
        "input_mode",
        "model_name",
        "model_version",
        "reference_table"
    ]):
        value = getattr(cfg, name)

        if not callable(value):
            print(f"{name}: {value}")
