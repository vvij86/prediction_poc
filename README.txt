from dataclasses import asdict

config = baseline.MultiHorizonBaselineConfig(
    horizon_months=1
)

print(asdict(config))
