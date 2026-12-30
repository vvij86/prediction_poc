import re
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

raw_features = feature_contract["raw_features"]

schema_map = {
    item["name"]: item["data_type"]
    for item in feature_contract["feature_schema"]
}

category_map = dict(zip(
    preprocessing_config["indexer_input_cols"],
    preprocessing_config["indexer_labels"]
))

# Inspect missing indicator transformations
sql_statement = preprocessing_config["sql_statement"]

missing_indicator_rules = re.findall(
    r"CASE\s+WHEN\s+`([^`]+)`\s+IS\s+NULL"
    r"(?:\s+OR\s+isnan\(\s*`[^`]+`\s*\))?"
    r"\s+THEN\s+1\s+ELSE\s+0\s+END"
    r"\s+AS\s+`([^`]+)`",
    sql_statement,
    flags=re.IGNORECASE
)

print("Missing indicator rules:",
      len(missing_indicator_rules))

print("Feature data types:",
      sorted(set(schema_map.values())))

# Create eight synthetic test cases
case_id = F.col("qa_case_id")
expressions = []

for name in raw_features:

    dtype = schema_map[name]

    if name in category_map:
        labels = category_map[name]

        unseen = "__QA_UNSEEN_CATEGORY__"

        while unseen in labels:
            unseen += "_NEW"

        value = (
            F.when(case_id == 3, F.lit(None))
            .when(case_id == 4, F.lit(unseen))
            .when(case_id == 5, F.lit(labels[-1]))
            .otherwise(F.lit(labels[0]))
        )

    else:
        value = (
            F.when(case_id == 2, F.lit(None))
            .when(case_id == 1, F.lit(1))
            .when(case_id == 7, F.lit(10))
            .otherwise(F.lit(0))
        )

        if dtype.lower() in ["double", "float"]:
            value = F.when(
                case_id == 6,
                F.lit(float("nan"))
            ).otherwise(value)

    expressions.append(
        value.cast(dtype).alias(name)
    )

synthetic_df = (
    spark.range(8)
    .withColumnRenamed("id", "qa_case_id")
    .select("qa_case_id", *expressions)
)

# Generate predictions using original fitted pipeline
reference_df = fitted_pipeline.transform(synthetic_df)

reference_results = (
    reference_df
    .select(
        "qa_case_id",
        vector_to_array(
            F.col(assembler_stage.getOutputCol())
        ).alias("expected_vector"),
        vector_to_array(
            F.col(xgb_stage.getProbabilityCol())
        )[1].alias("expected_probability")
    )
    .orderBy("qa_case_id")
    .collect()
)

assert len(reference_results) == 8

assert all(
    len(row["expected_vector"]) == 546
    for row in reference_results
), "Feature vector size mismatch"

print("\nReference prediction generation: PASSED")

for row in reference_results:
    probability = row["expected_probability"]

    print(
        "Case:", row["qa_case_id"],
        "| Probability:", round(probability, 6),
        "| Churn:", int(probability >= 0.64)
    )
