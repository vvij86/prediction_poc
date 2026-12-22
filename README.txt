import importlib.util
import importlib.metadata

print("Spark version:", spark.version)

print("\nCatBoost library availability:")

for module in ["catboost", "catboost_spark"]:
    available = importlib.util.find_spec(module) is not None
    print(f"{module}: {available}")

    if available:
        try:
            print(
                "Version:",
                importlib.metadata.version(module)
            )
        except importlib.metadata.PackageNotFoundError:
            print("Version metadata unavailable")

print("\nSpark configuration:")

for key in [
    "spark.executor.cores",
    "spark.task.cpus",
    "spark.executor.memory",
    "spark.driver.memory",
    "spark.dynamicAllocation.enabled"
]:
    print(f"{key}: {spark.sparkContext.getConf().get(key, 'Not explicitly configured')}")

print(
    "\nDefault parallelism:",
    spark.sparkContext.defaultParallelism
)
