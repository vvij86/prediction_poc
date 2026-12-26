# CELL 74
# XGBOOST THREE-FOLD TEMPORAL CV PRECHECK

import time
from pyspark.sql import functions as F

start_time = time.time()

CV_KEYS = ["account_id", "as_of_date"]
CV_TARGET = "target_churn_3m"

CV_FOLDS = [
    {
        "fold": "FOLD_1",
        "train_start": "2024-04-30",
        "train_end": "2024-06-30",
        "val_start": "2024-10-31",
        "val_end": "2024-11-30"
    },
    {
        "fold": "FOLD_2",
        "train_start": "2024-04-30",
        "train_end": "2024-08-31",
        "val_start": "2024-12-31",
        "val_end": "2025-01-31"
    },
    {
        "fold": "FOLD_3",
        "train_start": "2024-04-30",
        "train_end": "2025-01-31",
        "val_start": "2025-05-31",
        "val_end": "2025-06-30"
    }
]

print("=== THREE-FOLD TEMPORAL CV PRECHECK ===")

# 1. Prepare existing development population

cv_assignments = assignments

if "horizon_months" in cv_assignments.columns:
    cv_assignments = cv_assignments.filter(
        F.col("horizon_months") == 3
    )

cv_assignments = (
    cv_assignments
    .filter(
        F.col("split_type").isin(
            "TRAIN", "VALIDATION"
        )
    )
    .select(*CV_KEYS, "split_type")
)

cv_ground_truth = ground_truth

if "horizon_months" in cv_ground_truth.columns:
    cv_ground_truth = cv_ground_truth.filter(
        F.col("horizon_months") == 3
    )

cv_ground_truth = cv_ground_truth.select(
    *CV_KEYS,
    F.col(CV_TARGET).cast("double").alias("_cv_label")
)

cv_population = cv_assignments.join(
    cv_ground_truth,
    CV_KEYS,
    "left"
)

# 2. Monthly population inventory

print("\n=== MONTHLY POPULATION INVENTORY ===")

cv_monthly = (
    cv_population
    .groupBy("split_type", "as_of_date")
    .agg(
        F.count("*").alias("population"),
        F.countDistinct(
            *CV_KEYS
        ).alias("unique_keys"),
        F.sum("_cv_label").alias("positives"),
        F.sum(
            F.when(
                F.col("_cv_label").isin(0, 1), 0
            ).otherwise(1)
        ).alias("invalid_labels")
    )
    .orderBy("as_of_date", "split_type")
)

cv_monthly_rows = [
    row.asDict()
    for row in cv_monthly.collect()
]

for row in cv_monthly_rows:
    print(row)

assert all(
    row["population"] == row["unique_keys"]
    for row in cv_monthly_rows
), "Duplicate account snapshot records detected"

assert all(
    row["invalid_labels"] == 0
    for row in cv_monthly_rows
), "Invalid or unmatched ground truth"

expected_populations = {
    "TRAIN": 8298008,
    "VALIDATION": 1750292
}

for split, expected in expected_populations.items():

    actual = sum(
        row["population"]
        for row in cv_monthly_rows
        if row["split_type"] == split
    )

    print(split, "population:", actual)

    assert actual == expected, (
        f"{split} population mismatch"
    )

print("Population verification: PASSED")

# 3. Prepare fold inventory

print("\n=== FOLD INVENTORY ===")

cv_fold_summary = []

for fold in CV_FOLDS:

    train_rows = [
        row for row in cv_monthly_rows
        if fold["train_start"]
        <= str(row["as_of_date"])
        <= fold["train_end"]
    ]

    val_rows = [
        row for row in cv_monthly_rows
        if fold["val_start"]
        <= str(row["as_of_date"])
        <= fold["val_end"]
    ]

    assert train_rows and val_rows, (
        f"{fold['fold']} has missing months"
    )

    train_count = sum(
        r["population"] for r in train_rows
    )

    train_positive = sum(
        r["positives"] for r in train_rows
    )

    val_count = sum(
        r["population"] for r in val_rows
    )

    val_positive = sum(
        r["positives"] for r in val_rows
    )

    assert 0 < train_positive < train_count
    assert 0 < val_positive < val_count

    # Verify all training outcomes mature before
    # the first validation snapshot.

    gap_check = spark.range(1).select(
        F.add_months(
            F.to_date(F.lit(fold["train_end"])),
            3
        ).alias("train_outcome_end"),
        F.to_date(
            F.lit(fold["val_start"])
        ).alias("validation_start")
    ).first()

    assert (
        gap_check["train_outcome_end"]
        < gap_check["validation_start"]
    ), "Temporal outcome leakage risk"

    summary = {
        **fold,
        "train_months": len(train_rows),
        "validation_months": len(val_rows),
        "train_rows": train_count,
        "train_positives": train_positive,
        "train_churn_pct": round(
            100 * train_positive / train_count, 4
        ),
        "validation_rows": val_count,
        "validation_positives": val_positive,
        "validation_churn_pct": round(
            100 * val_positive / val_count, 4
        ),
        "train_validation_gap": "PASSED"
    }

    cv_fold_summary.append(summary)

    print("\n", summary)

display(spark.createDataFrame(cv_fold_summary))

# 4. Inspect existing fitted pipeline
# for reconstruction with new estimators.

print("\n=== XGBOOST PIPELINE CONFIGURATION ===")

for i, stage in enumerate(xgb_pipeline.stages):

    print("\nStage:", i, type(stage).__name__)

    for param, value in sorted(
        stage.extractParamMap().items(),
        key=lambda item: item[0].name
    ):
        if param.name == "statement":
            print("SQL statement: available")
        else:
            print(param.name, ":", value)

# 5. Final status

print("\n" + "=" * 65)
print("THREE-FOLD TEMPORAL CV PRECHECK COMPLETED")
print("Folds prepared:", len(cv_fold_summary))
print("Models trained: 0")
print("Models registered: 0")
print("Tables modified: 0")
print("Existing split assignments modified: No")
print("Ground truth modified: No")
print("TEST evaluated: No")
print("Reserved QA evaluated: No")

print(
    "Runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
