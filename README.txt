# CELL 10 - MAPPING VALIDATION

import importlib
import inspect
from pyspark.sql import functions as F

required_cols = [
    "account_id",
    "member_id",
    "fund_id",
    "fund_join_date",
    "current_account_fum_amount",
    "as_of_date"
]

print("=== INPUT FIELD VALIDATION ===")

display(
    features.agg(*[
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(f"{c}_nulls")
        for c in required_cols
    ])
)

print("\n=== EXISTING OUTPUT MAPPING LOGIC ===")

output_module = importlib.import_module(
    "03_ml_mscs_mrt_batch_output"
)

source = inspect.getsource(
    output_module.prepare_partial_output
).splitlines()

keywords = [
    "membernumber",
    "member_id",
    "monthkey",
    "current_account_fum_amount"
]

selected_lines = set()

for i, line in enumerate(source):
    if any(k in line.lower() for k in keywords):
        selected_lines.update(
            range(max(0, i-2), min(len(source), i+3))
        )

for i in sorted(selected_lines):
    print(f"{i+1}: {source[i]}")

print("\nDatabase writes: DISABLED")
