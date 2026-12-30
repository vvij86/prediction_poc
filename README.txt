import pandas as pd
import numpy as np
import re

cfg = preprocessing_config

# Validate supported pipeline settings
assert cfg["indexer_handle_invalid"] == "keep"
assert cfg["encoder_handle_invalid"] == "keep"
assert cfg["encoder_drop_last"] is True
assert cfg["xgb_sparse_optimization"] is False
assert pd.isna(cfg["imputer_missing_value"])
assert pd.isna(cfg["xgb_missing_value"])

# Verify the SQL transformer contains only
# the supported missing indicator expressions
sql_match = re.fullmatch(
    r"\s*SELECT\s+\*\s*,\s*(.*?)"
    r"\s+FROM\s+`?__THIS__`?\s*;?\s*",
    cfg["sql_statement"],
    flags=re.IGNORECASE | re.DOTALL
)

assert sql_match is not None, (
    "Unexpected SQL transformer structure"
)

sql_expressions = sql_match.group(1).split(",")

indicator_pattern = (
    r"\s*CASE\s+WHEN\s+`([^`]+)`\s+IS\s+NULL"
    r"(?:\s+OR\s+isnan\s*\(\s*`\1`\s*\))?"
    r"\s+THEN\s+1\s+ELSE\s+0\s+END"
    r"\s+AS\s+`([^`]+)`\s*"
)

rules = []

for expression in sql_expressions:
    match = re.fullmatch(
        indicator_pattern,
        expression,
        flags=re.IGNORECASE
    )

    assert match is not None, (
        "Unsupported SQL transformation"
    )

    rules.append(match.groups())

assert len(rules) == 78


# Prepare equivalent Python preprocessing
def preprocess_python(input_df):

    missing_columns = set(raw_features) - set(
        input_df.columns
    )

    assert not missing_columns, (
        f"Missing features: {missing_columns}"
    )

    output_vectors = []

    for record in input_df[raw_features].to_dict(
        orient="records"
    ):

        values = dict(record)

        # Stage 0: Missing value indicators
        for source, target in rules:
            values[target] = int(
                pd.isna(values[source])
            )

        # Stage 1: Fitted numeric imputation
        for source, target in zip(
            cfg["imputer_input_cols"],
            cfg["imputer_output_cols"]
        ):
            value = values[source]

            if pd.isna(value):
                value = cfg["imputer_values"][source]

            dtype = schema_map[source].lower()

            if dtype in ["int", "bigint"]:
                value = int(value)
            else:
                value = float(value)

            values[target] = value

        # Stage 2: Fitted category indexing
        for source, target, labels in zip(
            cfg["indexer_input_cols"],
            cfg["indexer_output_cols"],
            cfg["indexer_labels"]
        ):
            mapping = {
                label: i
                for i, label in enumerate(labels)
            }

            value = values[source]

            values[target] = (
                len(labels)
                if pd.isna(value)
                else mapping.get(
                    str(value), len(labels)
                )
            )

        # Stage 3: One-hot encoding
        for source, target, size in zip(
            cfg["encoder_input_cols"],
            cfg["encoder_output_cols"],
            cfg["encoder_category_sizes"]
        ):
            encoded = np.zeros(
                int(size),
                dtype=np.float64
            )

            index = int(values[source])

            if 0 <= index < size:
                encoded[index] = 1.0

            values[target] = encoded

        # Stage 4: Original feature assembly order
        vector = []

        for name in cfg["assembler_input_cols"]:

            value = values[name]

            if isinstance(value, np.ndarray):
                vector.extend(value.tolist())
            else:
                vector.append(float(value))

        output_vectors.append(vector)

    matrix = np.asarray(
        output_vectors,
        dtype=np.float64
    )

    assert matrix.shape[1] == 546

    return matrix


# Convert the eight synthetic Spark records
# into a lightweight Pandas DataFrame
synthetic_pdf = pd.DataFrame(
    [
        row.asDict()
        for row in synthetic_df
        .orderBy("qa_case_id")
        .collect()
    ],
    dtype=object
)

# Generate Python feature vectors
python_vectors = preprocess_python(synthetic_pdf)

# Get original Spark feature vectors
spark_vectors = np.asarray(
    [
        row["expected_vector"]
        for row in reference_results
    ],
    dtype=np.float64
)

# Verify preprocessing consistency
np.testing.assert_allclose(
    python_vectors,
    spark_vectors,
    rtol=0,
    atol=0,
    equal_nan=True
)

print("Feature vector comparison: PASSED")
print("Vector shape:", python_vectors.shape)

# Generate XGBoost predictions without Spark
dmatrix = xgboost.DMatrix(
    python_vectors,
    missing=np.nan,
    feature_names=reloaded_booster.feature_names
)

python_probabilities = reloaded_booster.predict(
    dmatrix
)

spark_probabilities = np.asarray(
    [
        row["expected_probability"]
        for row in reference_results
    ]
)

# Compare probabilities
comparison_df = pd.DataFrame({
    "test_case": range(8),
    "spark_probability": spark_probabilities,
    "python_probability": python_probabilities,
    "absolute_difference": np.abs(
        spark_probabilities - python_probabilities
    )
})

display(comparison_df)

np.testing.assert_allclose(
    python_probabilities,
    spark_probabilities,
    rtol=0,
    atol=1e-6
)

# Compare classification decisions
threshold = cfg["threshold"]

assert np.array_equal(
    python_probabilities >= threshold,
    spark_probabilities >= threshold
)

print("\nProbability comparison: PASSED")
print("Classification comparison: PASSED")

print(
    "Maximum probability difference:",
    comparison_df["absolute_difference"].max()
)

print("\nPython model parity smoke test: PASSED")
