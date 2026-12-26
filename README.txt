# CELL 73
# XGBOOST FULL TEST EVALUATION
# RF VS LR VS XGBOOST COMPARISON

import time
import json
import mlflow
import pandas as pd

from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)
from pyspark import StorageLevel

start_time = time.time()

EXPECTED_ROWS = 1689119
EXPECTED_POSITIVES = 23990

LABEL = "_comparison_actual_churn"
SCORE = "_xgb_positive_score"

THRESHOLDS = [0.845, 0.93]

xgb_test_scores = None

try:

    # 1. Verify saved model metadata

    print("=== XGBOOST MODEL METADATA ===")

    metadata_path = mlflow.artifacts.download_artifacts(
        artifact_uri=(
            f"runs:/{XGB_RUN_ID}/candidate_metadata.json"
        )
    )

    with open(metadata_path, "r") as f:
        xgb_metadata = json.load(f)

    print(json.dumps(xgb_metadata, indent=2))

    # 2. Load existing fitted pipeline

    print("\n=== LOADING XGBOOST PIPELINE ===")

    xgb_pipeline = mlflow.spark.load_model(
        XGB_MODEL_URI
    )

    print("Pipeline stages:", len(xgb_pipeline.stages))

    for i, stage in enumerate(xgb_pipeline.stages):
        print(i, type(stage).__name__)

    assert "xgb" in type(
        xgb_pipeline.stages[-1]
    ).__name__.lower(), (
        "Final pipeline stage is not an XGBoost model"
    )

    print("Pipeline loading: PASSED")

    # 3. Reuse verified Cell 71 TEST dataset

    print("\n=== TEST POPULATION VERIFICATION ===")

    xgb_test_data = lr_test_data

    assert LABEL in xgb_test_data.columns, (
        "Expected TEST label column not found"
    )

    test_check = xgb_test_data.agg(
        F.count("*").alias("rows"),
        F.countDistinct(
            "account_id", "as_of_date"
        ).alias("unique_keys"),
        F.sum(
            F.col(LABEL).cast("double")
        ).alias("positives"),
        F.sum(
            F.when(
                F.col(LABEL).isin(0, 1), 0
            ).otherwise(1)
        ).alias("invalid_labels")
    ).first().asDict()

    print(test_check)

    assert test_check["rows"] == EXPECTED_ROWS
    assert test_check["unique_keys"] == EXPECTED_ROWS
    assert test_check["positives"] == EXPECTED_POSITIVES
    assert test_check["invalid_labels"] == 0

    print("Population verification: PASSED")

    # 4. Scoring helper

    last_stage = xgb_pipeline.stages[-1]

    probability_col = "probability"

    for param_name in [
        "probabilityCol",
        "probability_col"
    ]:
        if last_stage.hasParam(param_name):
            probability_col = last_stage.getOrDefault(
                last_stage.getParam(param_name)
            )
            break

    def create_xgb_scores(df):

        transformed = xgb_pipeline.transform(df)

        assert probability_col in transformed.columns

        return transformed.select(
            "account_id",
            "as_of_date",
            F.col(LABEL).cast("double").alias(LABEL),
            F.when(
                F.col(probability_col).isNotNull(),
                vector_to_array(F.col(probability_col))[1]
            ).cast("double").alias(SCORE)
        )

    # 5. Smoke test

    print("\n=== 100 RECORD SCORING SMOKE TEST ===")

    smoke_scores = create_xgb_scores(
        xgb_test_data.limit(100)
    )

    smoke_check = smoke_scores.agg(
        F.count("*").alias("rows"),
        F.count(SCORE).alias("valid_scores"),
        F.min(SCORE).alias("min_score"),
        F.max(SCORE).alias("max_score")
    ).first().asDict()

    print(smoke_check)

    assert smoke_check["rows"] == 100
    assert smoke_check["valid_scores"] == 100
    assert smoke_check["min_score"] >= 0
    assert smoke_check["max_score"] <= 1

    print("XGBoost scoring smoke test: PASSED")

    # 6. Full distributed scoring

    print("\n=== FULL TEST SCORING STARTED ===")

    xgb_test_scores = create_xgb_scores(
        xgb_test_data
    ).persist(StorageLevel.MEMORY_AND_DISK)

    score_check = xgb_test_scores.agg(
        F.count("*").alias("rows"),
        F.min(SCORE).alias("min_score"),
        F.max(SCORE).alias("max_score"),
        F.avg(SCORE).alias("mean_score"),
        F.sum(
            F.when(
                F.col(SCORE).isNull()
                | F.isnan(F.col(SCORE))
                | (F.col(SCORE) < 0)
                | (F.col(SCORE) > 1),
                1
            ).otherwise(0)
        ).alias("invalid_scores")
    ).first().asDict()

    print(score_check)

    assert score_check["rows"] == EXPECTED_ROWS
    assert score_check["invalid_scores"] == 0

    # 7. Threshold-independent metrics

    print("\n=== XGBOOST TEST AUC METRICS ===")

    roc_auc = BinaryClassificationEvaluator(
        labelCol=LABEL,
        rawPredictionCol=SCORE,
        metricName="areaUnderROC"
    ).evaluate(xgb_test_scores)

    pr_auc = BinaryClassificationEvaluator(
        labelCol=LABEL,
        rawPredictionCol=SCORE,
        metricName="areaUnderPR"
    ).evaluate(xgb_test_scores)

    print("ROC-AUC:", roc_auc)
    print("PR-AUC:", pr_auc)

    # 8. Evaluate existing thresholds

    def evaluate_threshold(df, threshold):

        prediction = F.col(SCORE) >= threshold
        positive = F.col(LABEL) == 1
        negative = F.col(LABEL) == 0

        result = df.agg(
            F.sum(
                F.when(prediction & positive, 1)
                .otherwise(0)
            ).alias("tp"),
            F.sum(
                F.when(prediction & negative, 1)
                .otherwise(0)
            ).alias("fp"),
            F.sum(
                F.when(~prediction & positive, 1)
                .otherwise(0)
            ).alias("fn"),
            F.sum(
                F.when(~prediction & negative, 1)
                .otherwise(0)
            ).alias("tn")
        ).first().asDict()

        return result

    def build_result(
        model, threshold, tp, fp, fn, tn,
        roc_auc, pr_auc
    ):

        precision = (
            tp / (tp + fp)
            if tp + fp > 0 else 0.0
        )

        recall = (
            tp / (tp + fn)
            if tp + fn > 0 else 0.0
        )

        f2 = (
            5 * tp / (5 * tp + 4 * fn + fp)
            if 5 * tp + 4 * fn + fp > 0
            else 0.0
        )

        return {
            "model": model,
            "threshold": threshold,
            "population": tp + fp + fn + tn,
            "actual_churn": tp + fn,
            "predicted_churn": tp + fp,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn,
            "precision": precision,
            "recall": recall,
            "missed_churn_pct": 100 * (1 - recall),
            "f2": f2,
            "roc_auc": roc_auc,
            "pr_auc": pr_auc,
            "both_targets_met": (
                precision >= 0.60
                and recall >= 0.70
            )
        }

    xgb_results = []

    for threshold in THRESHOLDS:

        counts = evaluate_threshold(
            xgb_test_scores,
            threshold
        )

        result = build_result(
            "OPTUNA_XGBOOST",
            threshold,
            counts["tp"],
            counts["fp"],
            counts["fn"],
            counts["tn"],
            roc_auc,
            pr_auc
        )

        assert result["population"] == EXPECTED_ROWS
        assert result["actual_churn"] == EXPECTED_POSITIVES

        xgb_results.append(result)

        print("\n=== XGBOOST THRESHOLD:", threshold, "===")

        for key, value in result.items():
            print(f"{key}: {value}")

    # 9. Compare previously evaluated models

    rf_result = build_result(
        "OPTUNA_RANDOM_FOREST",
        0.036,
        618,
        2678,
        23372,
        1662451,
        0.6183286226049728,
        0.03601580324032222
    )

    lr_result = build_result(
        "TUNED_LOGISTIC_REGRESSION",
        0.25,
        162,
        197,
        23828,
        1664932,
        0.7291159593536704,
        0.04433471527858782
    )

    comparison_pdf = pd.DataFrame(
        [rf_result, lr_result] + xgb_results
    ).sort_values(
        "f2",
        ascending=False
    )

    print("\n=== FINAL THREE-MODEL TEST COMPARISON ===")

    display(comparison_pdf)

    print("\n=== FINAL COMPARISON TEXT ===")

    print(
        comparison_pdf.to_string(
            index=False,
            float_format=lambda x: f"{x:.6f}"
        )
    )

    # 10. Separate operational target assessment

    print("\n=== BUSINESS TARGET ASSESSMENT ===")

    print("Target precision: 60%")
    print("Target recall: 70%")

    if comparison_pdf["both_targets_met"].any():
        print("At least one configuration meets both targets")
    else:
        print("No evaluated configuration meets both targets")

    print(
        "Highest observed TEST F2 configuration:",
        comparison_pdf.iloc[0]["model"]
    )

    print(
        "This is a diagnostic comparison, "
        "not final production model approval."
    )

    print("\n" + "=" * 65)
    print("XGBOOST TEST EVALUATION COMPLETED")
    print("Models trained: 0")
    print("Models registered: 0")
    print("Tables modified: 0")
    print("Ground truth modified: No")
    print("Eligibility rules modified: No")
    print("Threshold retuning performed: No")
    print("Reserved QA dataset accessed: No")

finally:

    if xgb_test_scores is not None:
        xgb_test_scores.unpersist()

    print(
        "Runtime (minutes):",
        round((time.time() - start_time) / 60, 2)
    )
