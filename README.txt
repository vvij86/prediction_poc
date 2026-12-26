# CELL 75
# FULL-VOLUME XGBOOST THREE-FOLD TEMPORAL CV
# UPDATED: FOLD-SPECIFIC ALL-MISSING FEATURE HANDLING

import time
import gc
import math
import pandas as pd

from pyspark.sql import functions as F
from pyspark import StorageLevel

from pyspark.ml import Pipeline

from pyspark.ml.feature import (
    Imputer,
    StringIndexer,
    OneHotEncoder,
    SQLTransformer,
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
CV_MISSING_FEATURES = []

cv_final_model = None
CV_SELECTED_THRESHOLD = None


# =================================================
# 1. EXPERIMENT CONFIGURATION
# =================================================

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
print("Workers: 4")
print("Estimators: 200")
print("Maximum depth: 5")
print("Hyperparameter tuning: Disabled")
print("Existing Optuna configuration: Reused")
print("Execution: Sequential")
print("Class weighting: Fold-specific balanced")
print("All-missing feature handling: Enabled")


# =================================================
# 2. RECOVER EXISTING FEATURE CONTRACT
# =================================================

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

print(
    "Numeric features:",
    len(numeric_features)
)

print(
    "Categorical features:",
    len(categorical_features)
)

print(
    "Total raw features:",
    len(raw_features)
)

assert len(raw_features) == 82, (
    "Unexpected feature count"
)

missing_features = [
    name
    for name in raw_features
    if name not in features.columns
]

assert not missing_features, (
    f"Missing source features: {missing_features}"
)

print("Feature contract: PASSED")


# =================================================
# 3. COPY EXISTING PREPROCESSING PARAMETERS
# =================================================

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


# =================================================
# 4. CREATE FRESH FOLD-SPECIFIC PIPELINE
# =================================================

def create_cv_pipeline(fold_train, fold_name):

    input_cols = list(
        old_imputer.getInputCols()
    )

    output_cols = list(
        old_imputer.getOutputCols()
    )

    assert len(input_cols) == len(output_cols)

    # Existing SQL transformation is stateless.
    # Missing-value indicators are created first.

    sql_stage = old_sql.copy({})

    inspection_data = sql_stage.transform(
        fold_train
    )

    missing_value = old_imputer.getMissingValue()

    valid_expressions = []

    # Detect completely missing numeric columns
    # using ONLY the current fold's training data.

    for i, name in enumerate(input_cols):

        value = F.col(name).cast("double")

        valid = (
            value.isNotNull()
            & ~F.isnan(value)
        )

        if not math.isnan(float(missing_value)):

            valid = (
                valid
                & (value != float(missing_value))
            )

        valid_expressions.append(
            F.max(
                F.when(valid, 1).otherwise(0)
            ).alias(f"valid_{i}")
        )

    valid_counts = inspection_data.agg(
        *valid_expressions
    ).first().asDict()

    available_pairs = []
    missing_pairs = []

    for i, pair in enumerate(
        zip(input_cols, output_cols)
    ):

        if valid_counts[f"valid_{i}"] == 1:

            available_pairs.append(pair)

        else:

            missing_pairs.append(pair)

    print("\n=== FOLD IMPUTATION PRECHECK ===")

    print(
        "Normally imputed features:",
        len(available_pairs)
    )

    print(
        "Completely missing features:",
        len(missing_pairs)
    )

    for input_name, output_name in missing_pairs:

        print(
            input_name,
            "-> constant imputed output:",
            output_name
        )

        CV_MISSING_FEATURES.append({
            "fold": fold_name,
            "feature": input_name,
            "imputed_feature": output_name,
            "fallback_value": 0.0
        })

    assert available_pairs, (
        "All numeric training features are missing"
    )

    # Fit normal imputation only for columns
    # containing valid training values.

    imputer_stage = copy_parameters(
        old_imputer,
        Imputer(),
        [
            "strategy",
            "relativeError",
            "missingValue"
        ]
    )

    imputer_stage.setInputCols(
        [
            pair[0]
            for pair in available_pairs
        ]
    )

    imputer_stage.setOutputCols(
        [
            pair[1]
            for pair in available_pairs
        ]
    )

    # Completely missing training columns
    # receive a constant processed output.
    #
    # This is applied consistently to training
    # and validation through the fitted pipeline.
    #
    # Existing missing-value indicators remain.

    extra_imputation_stages = []

    if missing_pairs:

        constant_columns = ", ".join(
            f"CAST(0.0 AS DOUBLE) AS `{output_name}`"
            for _, output_name in missing_pairs
        )

        constant_imputation_stage = SQLTransformer(
            statement=(
                f"SELECT *, {constant_columns} "
                "FROM __THIS__"
            )
        )

        extra_imputation_stages.append(
            constant_imputation_stage
        )

    # Fresh categorical indexers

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

    # Fresh one-hot encoder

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

    # Existing stateless assembler configuration

    assembler_stage = old_assembler.copy({})

    # Fresh XGBoost estimator

    xgb_stage = SparkXGBClassifier(
        features_col=(
            old_assembler.getOutputCol()
        ),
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

    print("Fold preprocessing configuration: PASSED")

    return Pipeline(
        stages=[
            sql_stage,
            imputer_stage,
            *extra_imputation_stages,
            indexer_stage,
            encoder_stage,
            assembler_stage,
            xgb_stage
        ]
    )


# =================================================
# 5. PREPARE FEATURE INPUT
# =================================================

cv_feature_input = (
    features
    .select(
        *CV_KEYS,
        *raw_features
    )
    .withColumn(
        "_cv_feature_matched",
        F.lit(1)
    )
)


def prepare_fold_data(start_date, end_date):

    fold_population = (
        cv_population
        .filter(
            F.col("as_of_date").between(
                start_date,
                end_date
            )
        )
        .select(
            *CV_KEYS,
            CV_LABEL
        )
    )

    fold_features = cv_feature_input.filter(
        F.col("as_of_date").between(
            start_date,
            end_date
        )
    )

    return fold_population.join(
        fold_features,
        CV_KEYS,
        "left"
    )


# =================================================
# 6. VERIFY FOLD DATA
# =================================================

def verify_fold_data(
    df,
    expected_rows,
    expected_pos
):

    check = df.agg(

        F.count("*").alias("rows"),

        F.countDistinct(
            *CV_KEYS
        ).alias("unique_keys"),

        F.sum(
            CV_LABEL
        ).alias("positives"),

        F.sum(
            F.when(
                F.col(
                    "_cv_feature_matched"
                ).isNull(),
                1
            ).otherwise(0)
        ).alias("unmatched"),

        F.sum(
            F.when(
                F.col(CV_LABEL).isin(0, 1),
                0
            ).otherwise(1)
        ).alias("invalid_labels")

    ).first().asDict()

    print(check)

    assert check["rows"] == expected_rows, (
        "Unexpected population"
    )

    assert check["unique_keys"] == expected_rows, (
        "Duplicate account snapshot records"
    )

    assert check["positives"] == expected_pos, (
        "Unexpected positive population"
    )

    assert check["unmatched"] == 0, (
        "Unmatched feature records"
    )

    assert check["invalid_labels"] == 0, (
        "Invalid ground truth labels"
    )

    print("Data verification: PASSED")


# =================================================
# 7. PERFORMANCE METRICS
# =================================================

def calculate_cv_metrics(tp, fp, fn, tn):

    precision = (
        tp / (tp + fp)
        if tp + fp > 0
        else 0.0
    )

    recall = (
        tp / (tp + fn)
        if tp + fn > 0
        else 0.0
    )

    f2 = (
        5 * tp
        / (5 * tp + 4 * fn + fp)
        if 5 * tp + 4 * fn + fp > 0
        else 0.0
    )

    return {
        "tp": int(tp),
        "fp": int(fp),
        "fn": int(fn),
        "tn": int(tn),
        "precision": precision,
        "recall": recall,
        "missed_churn_pct": 100 * (1 - recall),
        "f2": f2
    }


# =================================================
# 8. EFFICIENT THRESHOLD COMPARISON
# =================================================

def evaluate_cv_thresholds(
    scores,
    fold_name,
    total_rows,
    total_positives
):

    bucketizer = Bucketizer(
        splits=(
            CV_THRESHOLDS
            + [float("inf")]
        ),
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

    for i in reversed(
        range(len(CV_THRESHOLDS))
    ):

        rows, positives = counts.get(
            i,
            (0, 0)
        )

        predicted_positive += rows
        tp += positives

        fp = predicted_positive - tp
        fn = total_positives - tp

        tn = (
            total_rows
            - total_positives
            - fp
        )

        results.append({
            "fold": fold_name,
            "threshold": CV_THRESHOLDS[i],
            **calculate_cv_metrics(
                tp,
                fp,
                fn,
                tn
            )
        })

    assert predicted_positive == total_rows

    assert tp == total_positives

    return results


# =================================================
# 9. EXECUTE THREE FOLDS SEQUENTIALLY
# =================================================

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

    print(
        "Training period:",
        fold["train_start"],
        "to",
        fold["train_end"]
    )

    print(
        "Validation period:",
        fold["val_start"],
        "to",
        fold["val_end"]
    )

    print(
        "Expected training rows:",
        fold["train_rows"]
    )

    print(
        "Expected validation rows:",
        fold["validation_rows"]
    )

    print("=" * 70)

    try:

        # -----------------------------------------
        # A. Prepare training population
        # -----------------------------------------

        print("\n=== TRAIN PREPARATION ===")

        train_data = prepare_fold_data(
            fold["train_start"],
            fold["train_end"]
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        print("TRAIN verification:")

        verify_fold_data(
            train_data,
            fold["train_rows"],
            fold["train_positives"]
        )

        # -----------------------------------------
        # B. Calculate fold-specific class weights
        # -----------------------------------------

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
            ).otherwise(
                F.lit(1.0)
            )
        )

        # -----------------------------------------
        # C. Fresh fold-specific preprocessing
        # -----------------------------------------

        cv_pipeline = create_cv_pipeline(
            train_weighted,
            fold_name
        )

        # -----------------------------------------
        # D. Train XGBoost
        # -----------------------------------------

        print("\n=== TRAINING STARTED ===")

        training_start_time = time.time()

        fold_model = cv_pipeline.fit(
            train_weighted
        )

        training_minutes = round(
            (
                time.time()
                - training_start_time
            ) / 60,
            2
        )

        print("Training: COMPLETED")

        print(
            "Training minutes:",
            training_minutes
        )

        # Free training cache before validation.

        train_data.unpersist()
        train_weighted = None

        gc.collect()

        # -----------------------------------------
        # E. Prepare validation population
        # -----------------------------------------

        print("\n=== VALIDATION PREPARATION ===")

        val_data = prepare_fold_data(
            fold["val_start"],
            fold["val_end"]
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        print("VALIDATION verification:")

        verify_fold_data(
            val_data,
            fold["validation_rows"],
            fold["validation_positives"]
        )

        # -----------------------------------------
        # F. Distributed validation scoring
        # -----------------------------------------

        print("\n=== VALIDATION SCORING ===")

        scored_data = (
            fold_model.transform(val_data)
            .select(
                F.col(CV_LABEL),

                F.when(
                    F.col(
                        "probability"
                    ).isNotNull(),

                    vector_to_array(
                        F.col("probability")
                    )[1]
                ).cast("double").alias(
                    CV_SCORE
                )
            )
            .persist(
                StorageLevel.MEMORY_AND_DISK
            )
        )

        score_check = scored_data.agg(

            F.count("*").alias("rows"),

            F.min(
                CV_SCORE
            ).alias("min_score"),

            F.max(
                CV_SCORE
            ).alias("max_score"),

            F.avg(
                CV_SCORE
            ).alias("mean_score"),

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

        assert (
            score_check["invalid_scores"] == 0
        )

        print("Validation scoring: PASSED")

        val_data.unpersist()

        # -----------------------------------------
        # G. Calculate AUC metrics
        # -----------------------------------------

        print("\n=== AUC METRICS ===")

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

        print("ROC-AUC:", roc_auc)
        print("PR-AUC:", pr_auc)

        # -----------------------------------------
        # H. Evaluate validation thresholds
        # -----------------------------------------

        print("\n=== THRESHOLD EVALUATION ===")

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

        fold_pdf = pd.DataFrame(
            threshold_results
        )

        best_f2 = fold_pdf.sort_values(
            [
                "f2",
                "precision"
            ],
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

        recall_eligible = fold_pdf[
            fold_pdf["recall"] >= 0.70
        ]

        max_precision_r70 = (
            float(
                recall_eligible[
                    "precision"
                ].max()
            )
            if not recall_eligible.empty
            else None
        )

        # -----------------------------------------
        # I. Record fold performance
        # -----------------------------------------

        fold_result = {

            "fold": fold_name,

            "training_rows":
                fold["train_rows"],

            "validation_rows":
                fold["validation_rows"],

            "positive_weight":
                positive_weight,

            "all_missing_features":
                sum(
                    1
                    for item in CV_MISSING_FEATURES
                    if item["fold"] == fold_name
                ),

            "roc_auc":
                roc_auc,

            "pr_auc":
                pr_auc,

            "best_f2":
                float(best_f2["f2"]),

            "best_threshold":
                float(best_f2["threshold"]),

            "precision_at_best_f2":
                float(best_f2["precision"]),

            "recall_at_best_f2":
                float(best_f2["recall"]),

            "tp_at_best_f2":
                int(best_f2["tp"]),

            "fp_at_best_f2":
                int(best_f2["fp"]),

            "fn_at_best_f2":
                int(best_f2["fn"]),

            "max_recall_at_precision_60":
                max_recall_p60,

            "max_precision_at_recall_70":
                max_precision_r70,

            "both_targets_met":
                bool(
                    (
                        (fold_pdf["precision"] >= 0.60)
                        & (fold_pdf["recall"] >= 0.70)
                    ).any()
                ),

            "training_minutes":
                training_minutes,

            "runtime_minutes":
                round(
                    (
                        time.time()
                        - fold_start_time
                    ) / 60,
                    2
                )
        }

        CV_RESULTS.append(fold_result)

        print("\n=== FOLD RESULT ===")

        for key, value in fold_result.items():

            print(f"{key}: {value}")

        # Retain full TRAIN fitted model.

        if fold_name == "FOLD_3":

            cv_final_model = fold_model

        print("\nFold completed:", fold_name)

        print(
            "Folds completed so far:",
            len(CV_RESULTS),
            "/ 3"
        )

    finally:

        # Release caches even if an error occurs.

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


# =================================================
# 10. VERIFY ALL FOLDS COMPLETED
# =================================================

assert len(CV_RESULTS) == 3, (
    "Not all temporal folds completed"
)

assert cv_final_model is not None, (
    "Final fold model is unavailable"
)

print("\n=== THREE-FOLD PERFORMANCE ===")

cv_results_pdf = pd.DataFrame(
    CV_RESULTS
)

display(
    cv_results_pdf
)

print(
    cv_results_pdf.to_string(
        index=False
    )
)


# =================================================
# 11. HISTORICAL FEATURE AVAILABILITY REPORT
# =================================================

print("\n=== COMPLETELY MISSING FEATURES ===")

if CV_MISSING_FEATURES:

    cv_missing_pdf = pd.DataFrame(
        CV_MISSING_FEATURES
    )

    display(cv_missing_pdf)

    print(
        cv_missing_pdf.to_string(
            index=False
        )
    )

else:

    print(
        "No completely missing numeric "
        "features detected"
    )


# =================================================
# 12. COMMON THRESHOLD SELECTION
# =================================================

cv_threshold_pdf = pd.DataFrame(
    CV_THRESHOLD_RESULTS
)

cv_common_thresholds = (
    cv_threshold_pdf
    .groupby(
        "threshold",
        as_index=False
    )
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

cv_common_thresholds = (
    cv_common_thresholds[
        cv_common_thresholds["folds"] == 3
    ].copy()
)

assert not cv_common_thresholds.empty

cv_common_thresholds[
    "both_targets_all_folds"
] = (

    (cv_common_thresholds["min_precision"] >= 0.60)

    &

    (cv_common_thresholds["min_recall"] >= 0.70)

)

eligible_common = cv_common_thresholds[
    cv_common_thresholds["both_targets_all_folds"]
]

if not eligible_common.empty:

    selection_pool = eligible_common

    selection_reason = (
        "Both working targets met "
        "in every validation fold"
    )

else:

    selection_pool = cv_common_thresholds

    selection_reason = (
        "Targets not met across all folds; "
        "diagnostic maximum mean F2 only"
    )

cv_selected = selection_pool.sort_values(
    [
        "mean_f2",
        "min_f2",
        "mean_precision"
    ],
    ascending=False
).iloc[0]

CV_SELECTED_THRESHOLD = float(
    cv_selected["threshold"]
)

print("\n=== COMMON THRESHOLD SELECTION ===")

print(
    "Selection reason:",
    selection_reason
)

print(
    cv_selected.to_string()
)

print(
    "Selected validation threshold:",
    CV_SELECTED_THRESHOLD
)


# =================================================
# 13. PERFORMANCE AT COMMON THRESHOLD
# =================================================

print(
    "\n=== PERFORMANCE AT COMMON THRESHOLD ==="
)

selected_fold_performance = (
    cv_threshold_pdf[
        cv_threshold_pdf["threshold"]
        == CV_SELECTED_THRESHOLD
    ]
)

display(
    selected_fold_performance
)

print(
    selected_fold_performance.to_string(
        index=False
    )
)


# =================================================
# 14. TOP 10 COMMON THRESHOLDS
# =================================================

print("\n=== TOP 10 COMMON THRESHOLDS ===")

display(

    cv_common_thresholds.sort_values(
        "mean_f2",
        ascending=False
    ).head(10)

)


# =================================================
# 15. BUSINESS TARGET ASSESSMENT
# =================================================

print("\n=== BUSINESS TARGET ASSESSMENT ===")

print("Target precision: 60%")
print("Target recall: 70%")

if cv_selected["both_targets_all_folds"]:

    print(
        "Both targets met across all "
        "three validation folds"
    )

else:

    print(
        "No common threshold satisfies both "
        "targets across all validation folds"
    )

    print(
        "Selected configuration remains "
        "a diagnostic candidate"
    )


# =================================================
# 16. FINAL STATUS
# =================================================

print("\n" + "=" * 70)

print(
    "XGBOOST THREE-FOLD TEMPORAL CV COMPLETED"
)

print(
    "Folds completed:",
    len(CV_RESULTS)
)

print(
    "Models trained:",
    len(CV_RESULTS)
)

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
    "Selected validation threshold:",
    CV_SELECTED_THRESHOLD
)

print(
    "Total runtime (minutes):",
    round(
        (
            time.time()
            - start_time
        ) / 60,
        2
    )
)
