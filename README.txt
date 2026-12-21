from importlib.metadata import version

print("SDK:", version("databricks-sdk"))
print("Pydantic:", version("pydantic"))
print("Protobuf:", version("protobuf"))

from databricks.sdk.config import Config
