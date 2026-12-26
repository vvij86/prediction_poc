FEATURE_TABLE = (
    "mer_wealth_dev.mer_wealth_mra_mlops."
    "member_retention_features_v2"
)





from pathlib import Path

module_dir = Path(
    "/Workspace/Shared/vijay.vignesh@marsh.com/"
    ".bundle/member_retention/dev/files/notebook/"
)

if str(module_dir) not in sys.path:
    sys.path.insert(0, str(module_dir))









  unmapped_slots = sorted(normalized_set - saved_features)



