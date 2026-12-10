import json

from ml_mscs_mrt_lightgbm_model import (
    collect_lightgbm_runtime_precheck
)

runtime_precheck = collect_lightgbm_runtime_precheck(spark)

print(json.dumps(runtime_precheck, indent=2, default=str))

=======

