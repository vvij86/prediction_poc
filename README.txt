# CELL 75
# FULL-VOLUME XGBOOST THREE-FOLD TEMPORAL CV

import time
import gc
import pandas as pd

from pyspark.sql import functions as F
from pyspark import StorageLevel

from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    Imputer,
    StringIndexer,
    OneHotEncoder,
    Bucketizer
)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)

from xgboost.spark import SparkXGBClassifier

start_time = time.time()

CV_LABEL = "_cv_label"
CV_WEIGHT = "class_weight"
CV_SCORE = "_cv_positive_score"

CV_RESULTS = []
CV_THRESHOLD_RESULTS = []

cv_final_model = None

# Existing thresholds plus 0.01 grid

CV_THRESHOLDS = sorted(
    set(
        [i / 100 for i in range(101)]
        + [0.845, 0.93]
    )
)

print("=== XGBOOST TEMPORAL CV CONFIGURATION ===")

print("Folds:", len(CV_FOLDS))
print("Training fraction: 100%")
print("Thresholds:", len(CV_THRESHOLDS))
print("Hyperparameter tuning: Disabled")
print("Existing Optuna configuration: Reused")

# -------------------------------------------------
# 1. Recover existing preprocessing configuration
# -------------------------------------------------

(
    old_sql,
    old_imputer,
    old_indexer,
    old_encoder,
    old_assembler,
    old_xgb
) = xgb_pipeline.stages

numeric_features = list(
    old_imputer.getInputCols()
)

categorical_features = list(
    old_indexer.getInputCols()
)

raw_features = list(
    dict.fromkeys(
        numeric_features + categorical_features
    )
)

print("\n=== FEATURE CONTRACT ===")

print("Numeric features:", len(numeric_features))

print(
    "Categorical features:",
    len(categorical_features)
)

print("Total raw features:", len(raw_features))

assert len(raw_features) == 82

missing_features = [
    c for c in raw_features
    if c not in features.columns
]

assert not missing_features, (
    f"Missing features: {missing_features}"
)

# -------------------------------------------------
# 2. Fresh preprocessing and model per fold
# -------------------------------------------------

def copy_parameters(source, destination, names):

    for name in names:

        if (
            source.hasParam(name)
            and destination.hasParam(name)
        ):

            source_param = source.getParam(name)

            if source.isDefined(source_param):

                value = source.getOrDefault(
                    source_param
                )

                destination.set(
                    destination.getParam(name),
                    value
                )

    return destination


def create_cv_pipeline():

    # SQLTransformer and assembler are stateless.

    sql_stage = old_sql.copy({})

    imputer_stage = copy_parameters(
        old_imputer,
        Imputer(),
        [
            "inputCols",
            "outputCols",
            "strategy",
            "relativeError",
            "missingValue"
        ]
    )

    indexer_stage = copy_parameters(
        old_indexer,
        StringIndexer(),
        [
            "inputCols",
            "outputCols",
            "handleInvalid",
            "stringOrderType"
        ]
    )

    encoder_stage = copy_parameters(
        old_encoder,
        OneHotEncoder(),
        [
            "inputCols",
            "outputCols",
            "handleInvalid",
            "dropLast"
        ]
    )

    assembler_stage = old_assembler.copy({})

    xgb_stage = SparkXGBClassifier(
        features_col=old_assembler.getOutputCol(),
        label_col=CV_LABEL,
        weight_col=CV_WEIGHT,
        probability_col="probability",
        prediction_col="prediction",
        raw_prediction_col="rawPrediction",
        num_workers=4,
        n_estimators=200,
        max_depth=5,
        learning_rate=0.10553313644875513,
        subsample=0.6610062356692044,
        colsample_bytree=0.9328174871776966,
        tree_method="hist",
        random_state=42
    )

    return Pipeline(
        stages=[
            sql_stage,
            imputer_stage,
            indexer_stage,
            encoder_stage,
            assembler_stage,
            xgb_stage
        ]
    )

# -------------------------------------------------
# 3. Prepare feature input
# -------------------------------------------------

cv_feature_input = (
    features
    .select(*CV_KEYS, *raw_features)
    .withColumn("_cv_feature_matched", F.lit(1))
)

def prepare_fold_data(start_date, end_date):

    fold_population = cv_population.filter(
        F.col("as_of_date").between(
            start_date, end_date
        )
    ).select(
        *CV_KEYS,
        CV_LABEL
    )

    fold_features = cv_feature_input.filter(
        F.col("as_of_date").between(
            start_date, end_date
        )
    )

    return fold_population.join(
        fold_features,
        CV_KEYS,
        "left"
    )

def verify_fold_data(df, expected_rows, expected_pos):

    check = df.agg(
        F.count("*").alias("rows"),
        F.sum(CV_LABEL).alias("positives"),
        F.sum(
            F.when(
                F.col("_cv_feature_matched").isNull(),
                1
            ).otherwise(0)
        ).alias("unmatched"),
        F.sum(
            F.when(
                F.col(CV_LABEL).isin(0, 1), 0
            ).otherwise(1)
        ).alias("invalid_labels")
    ).first().asDict()

    print(check)

    assert check["rows"] == expected_rows
    assert check["positives"] == expected_pos
    assert check["unmatched"] == 0
    assert check["invalid_labels"] == 0

# -------------------------------------------------
# 4. Efficient validation threshold analysis
# -------------------------------------------------

def calculate_cv_metrics(tp, fp, fn, tn):

    precision = (
        tp / (tp + fp)
        if tp + fp else 0.0
    )

    recall = (
        tp / (tp + fn)
        if tp + fn else 0.0
    )

    f2 = (
        5 * tp / (5 * tp + 4 * fn + fp)
        if 5 * tp + 4 * fn + fp else 0.0
    )

    return {
        "tp": int(tp),
        "fp": int(fp),
        "fn": int(fn),
        "tn": int(tn),
        "precision": precision,
        "recall": recall,
        "f2": f2
    }


def evaluate_cv_thresholds(
    scores,
    fold_name,
    total_rows,
    total_positives
):

    bucketizer = Bucketizer(
        splits=CV_THRESHOLDS + [float("inf")],
        inputCol=CV_SCORE,
        outputCol="_threshold_bucket",
        handleInvalid="error"
    )

    bucket_counts = (
        bucketizer.transform(scores)
        .groupBy("_threshold_bucket")
        .agg(
            F.count("*").alias("rows"),
            F.sum(CV_LABEL).alias("positives")
        )
        .collect()
    )

    counts = {
        int(row["_threshold_bucket"]): (
            int(row["rows"]),
            int(row["positives"])
        )
        for row in bucket_counts
    }

    predicted_positive = 0
    tp = 0

    results = []

    for i in reversed(range(len(CV_THRESHOLDS))):

        rows, positives = counts.get(i, (0, 0))

        predicted_positive += rows
        tp += positives

        fp = predicted_positive - tp
        fn = total_positives - tp
        tn = total_rows - total_positives - fp

        results.append({
            "fold": fold_name,
            "threshold": CV_THRESHOLDS[i],
            **calculate_cv_metrics(tp, fp, fn, tn)
        })

    assert predicted_positive == total_rows
    assert tp == total_positives

    return results

# -------------------------------------------------
# 5. Train each temporal fold sequentially
# -------------------------------------------------

for fold in cv_fold_summary:

    fold_start_time = time.time()

    train_data = None
    val_data = None
    scored_data = None
    fold_model = None
    train_weighted = None

    fold_name = fold["fold"]

    print("\n" + "=" * 70)
    print("STARTING:", fold_name)
    print(fold)
    print("=" * 70)

    try:

        # Prepare data

        train_data = prepare_fold_data(
            fold["train_start"],
            fold["train_end"]
        ).persist(StorageLevel.MEMORY_AND_DISK)

        val_data = prepare_fold_data(
            fold["val_start"],
            fold["val_end"]
        ).persist(StorageLevel.MEMORY_AND_DISK)

        print("\nTRAIN verification:")

        verify_fold_data(
            train_data,
            fold["train_rows"],
            fold["train_positives"]
        )

        print("\nVALIDATION verification:")

        verify_fold_data(
            val_data,
            fold["validation_rows"],
            fold["validation_positives"]
        )

        # Fold-specific balanced class weights

        positive_weight = (
            fold["train_rows"]
            - fold["train_positives"]
        ) / fold["train_positives"]

        print("Negative class weight: 1.0")

        print(
            "Positive class weight:",
            positive_weight
        )

        train_weighted = train_data.withColumn(
            CV_WEIGHT,
            F.when(
                F.col(CV_LABEL) == 1,
                F.lit(float(positive_weight))
            ).otherwise(F.lit(1.0))
        )

        # Create fresh estimators

        cv_pipeline = create_cv_pipeline()

        print("\n=== TRAINING STARTED ===")

        fold_model = cv_pipeline.fit(
            train_weighted
        )

        print("Training: COMPLETED")

        train_data.unpersist()
        train_weighted = None

        # Validation scoring

        print("\n=== VALIDATION SCORING ===")

        scored_data = (
            fold_model.transform(val_data)
            .select(
                F.col(CV_LABEL),
                vector_to_array(
                    F.col("probability")
                )[1].alias(CV_SCORE)
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        score_check = scored_data.agg(
            F.count("*").alias("rows"),
            F.min(CV_SCORE).alias("min_score"),
            F.max(CV_SCORE).alias("max_score"),
            F.sum(
                F.when(
                    F.col(CV_SCORE).isNull()
                    | F.isnan(F.col(CV_SCORE))
                    | (F.col(CV_SCORE) < 0)
                    | (F.col(CV_SCORE) > 1),
                    1
                ).otherwise(0)
            ).alias("invalid_scores")
        ).first().asDict()

        print(score_check)

        assert (
            score_check["rows"]
            == fold["validation_rows"]
        )

        assert score_check["invalid_scores"] == 0

        val_data.unpersist()

        # Threshold-independent metrics

        roc_auc = BinaryClassificationEvaluator(
            labelCol=CV_LABEL,
            rawPredictionCol=CV_SCORE,
            metricName="areaUnderROC"
        ).evaluate(scored_data)

        pr_auc = BinaryClassificationEvaluator(
            labelCol=CV_LABEL,
            rawPredictionCol=CV_SCORE,
            metricName="areaUnderPR"
        ).evaluate(scored_data)

        # Threshold comparison

        threshold_results = (
            evaluate_cv_thresholds(
                scored_data,
                fold_name,
                int(fold["validation_rows"]),
                int(fold["validation_positives"])
            )
        )

        CV_THRESHOLD_RESULTS.extend(
            threshold_results
        )

        fold_pdf = pd.DataFrame(threshold_results)

        best_f2 = fold_pdf.sort_values(
            ["f2", "precision"],
            ascending=False
        ).iloc[0]

        eligible = fold_pdf[
            fold_pdf["precision"] >= 0.60
        ]

        max_recall_p60 = (
            float(eligible["recall"].max())
            if not eligible.empty
            else None
        )

        fold_result = {
            "fold": fold_name,
            "training_rows": fold["train_rows"],
            "validation_rows": fold["validation_rows"],
            "positive_weight": positive_weight,
            "roc_auc": roc_auc,
            "pr_auc": pr_auc,
            "best_f2": float(best_f2["f2"]),
            "best_threshold": float(
                best_f2["threshold"]
            ),
            "precision_at_best_f2": float(
                best_f2["precision"]
            ),
            "recall_at_best_f2": float(
                best_f2["recall"]
            ),
            "max_recall_at_precision_60": max_recall_p60,
            "both_targets_met": bool(
                (
                    (fold_pdf["precision"] >= 0.60)
                    & (fold_pdf["recall"] >= 0.70)
                ).any()
            ),
            "runtime_minutes": round(
                (time.time() - fold_start_time)
                / 60, 2
            )
        }

        CV_RESULTS.append(fold_result)

        print("\n=== FOLD RESULT ===")

        for key, value in fold_result.items():
            print(f"{key}: {value}")

        # Retain the full TRAIN fitted model.

        if fold_name == "FOLD_3":
            cv_final_model = fold_model

    finally:

        for df in [
            scored_data,
            val_data,
            train_data
        ]:
            if df is not None:
                df.unpersist()

        train_weighted = None
        fold_model = None

        gc.collect()

# -------------------------------------------------
# 6. Compare fold-level results
# -------------------------------------------------

print("\n=== THREE-FOLD PERFORMANCE ===")

cv_results_pdf = pd.DataFrame(CV_RESULTS)

display(cv_results_pdf)

print(
    cv_results_pdf.to_string(index=False)
)

# -------------------------------------------------
# 7. Select one common validation threshold
# -------------------------------------------------

cv_threshold_pdf = pd.DataFrame(
    CV_THRESHOLD_RESULTS
)

cv_common_thresholds = (
    cv_threshold_pdf
    .groupby("threshold", as_index=False)
    .agg(
        folds=("fold", "nunique"),
        mean_precision=("precision", "mean"),
        mean_recall=("recall", "mean"),
        mean_f2=("f2", "mean"),
        min_precision=("precision", "min"),
        min_recall=("recall", "min"),
        min_f2=("f2", "min")
    )
)

cv_common_thresholds = cv_common_thresholds[
    cv_common_thresholds["folds"] == 3
].copy()

assert not cv_common_thresholds.empty

cv_common_thresholds["both_targets_all_folds"] = (
    (cv_common_thresholds["min_precision"] >= 0.60)
    & (cv_common_thresholds["min_recall"] >= 0.70)
)

eligible_common = cv_common_thresholds[
    cv_common_thresholds["both_targets_all_folds"]
]

if not eligible_common.empty:

    selection_pool = eligible_common

    selection_reason = (
        "Both working targets met in every fold"
    )

else:

    selection_pool = cv_common_thresholds

    selection_reason = (
        "Targets not met across all folds; "
        "diagnostic maximum mean F2 only"
    )

cv_selected = selection_pool.sort_values(
    ["mean_f2", "min_f2", "mean_precision"],
    ascending=False
).iloc[0]

CV_SELECTED_THRESHOLD = float(
    cv_selected["threshold"]
)

print("\n=== COMMON THRESHOLD SELECTION ===")

print("Selection reason:", selection_reason)

print(cv_selected.to_string())

print(
    "Selected validation threshold:",
    CV_SELECTED_THRESHOLD
)

print("\n=== PERFORMANCE AT COMMON THRESHOLD ===")

selected_fold_performance = cv_threshold_pdf[
    cv_threshold_pdf["threshold"]
    == CV_SELECTED_THRESHOLD
]

display(selected_fold_performance)

print(
    selected_fold_performance.to_string(index=False)
)

print("\n=== TOP 10 COMMON THRESHOLDS ===")

display(
    cv_common_thresholds.sort_values(
        "mean_f2",
        ascending=False
    ).head(10)
)

# -------------------------------------------------
# 8. Final status
# -------------------------------------------------

print("\n" + "=" * 70)
print("XGBOOST THREE-FOLD TEMPORAL CV COMPLETED")
print("Folds completed:", len(CV_RESULTS))
print("Models trained:", len(CV_RESULTS))
print("Models explicitly registered: 0")
print("Tables modified: 0")
print("Ground truth modified: No")
print("Eligibility rules modified: No")
print("Original split assignments modified: No")
print("Later TEST evaluated: No")
print("Reserved QA evaluated: No")

print(
    "Fold 3 model retained in session:",
    cv_final_model is not None
)

print(
    "Total runtime (minutes):",
    round((time.time() - start_time) / 60, 2)
)
