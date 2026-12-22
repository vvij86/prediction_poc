from pprint import pprint

print(
    "Available driver memory (MB):",
    catboost_runtime.get("available_driver_memory_mb")
)

pprint(catboost_runtime.get("memory"))

print("Warnings:", catboost_runtime.get("warnings"))
