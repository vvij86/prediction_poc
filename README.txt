dbutils.library.restartPython()


from databricks.sdk.config import Config
from importlib.metadata import version

assert version("databricks-sdk") == "0.67.0"
assert version("pydantic") == "2.10.6"
assert version("protobuf") == "5.29.4"

import ml_mscs_mrt_baseline_model as baseline

print("Compatibility check passed")
