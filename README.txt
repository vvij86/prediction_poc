from pyspark.ml.linalg import Vectors
from xgboost.spark import SparkXGBClassifier

sample_df = spark.createDataFrame(
    [(float(i % 2), Vectors.dense(
        float(i), float(i % 5)
    )) for i in range(1000)],
    ["label", "features"]
).repartition(2)

smoke_model = SparkXGBClassifier(
    num_workers=2,
    n_estimators=2,
    max_depth=2,
    device="cpu"
)

smoke_model.fit(sample_df)

print("Distributed XGBoost training check PASSED")
