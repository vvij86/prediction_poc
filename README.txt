# CELL 77
# SAVE AND VERIFY DEV XGBOOST MODEL CANDIDATE
# FOR DEV BATCH SCORING AND SUBSEQUENT QA PROMOTION

import time
import json
import mlflow
import pandas as pd

from pyspark.sql import functions as F

from pyspark.ml.functions import vector_to_array

from pyspark import StorageLevel

from mlflow.tracking import MlflowClient


start_time = time.time()


# =================================================
# 1. DEV MODEL CONFIGURATION
# =================================================

DEV_MODEL_NAME = "XGBOOST_TEMPORAL_CV"

DEV_RUN_NAME = (
    "XGBOOST_TEMPORAL_CV_3M_DEV_CANDIDATE"
)

DEV_ARTIFACT_NAME = (
    "xgb_temporal_cv_3m_dev_pipeline"
)

DEV_MODEL_STATUS = "DEV_CANDIDATE_FOR_QA"

DEV_THRESHOLD = 0.64

DEV_RUN_ID = None

DEV_MODEL_URI = None

smoke_input = None


print("=== DEV MODEL CONFIGURATION ===")

print("Model name:", DEV_MODEL_NAME)

print("Run name:", DEV_RUN_NAME)

print("Artifact name:", DEV_ARTIFACT_NAME)

print("Environment: DEV")

print("Model status:", DEV_MODEL_STATUS)

print("Prediction horizon: 3 months")

print("Selected threshold:", DEV_THRESHOLD)

print("Production approval: Pending")


# =================================================
# 2. VERIFY REQUIRED MODEL OBJECTS
# =================================================

print("\n=== DEV CANDIDATE VERIFICATION ===")

assert (

    globals().get("cv_final_model")
    is not None

), "CV model unavailable in session"

assert len(CV_RESULTS) == 3, (
    "Not all temporal folds completed"
)

assert len(raw_features) == 82, (
    "Unexpected raw feature count"
)

assert len(numeric_features) == 78

assert len(categorical_features) == 4

assert abs(

    CV_SELECTED_THRESHOLD - DEV_THRESHOLD

) < 1e-9, (
    "Unexpected model threshold"
)

assert cv_test_result["population"] == 1689119

assert cv_test_result["actual_churn"] == 23990

assert cv_test_result["tp"] == 6656

assert cv_test_result["fn"] == 17334

assert cv_test_result["fp"] == 132052

assert cv_test_result["tn"] == 1533077

assert mlflow.active_run() is None, (

    "An MLflow run is already active. "
    "Do not close it automatically."

)

print(
    "Temporal folds completed:",
    len(CV_RESULTS)
)

print(
    "Raw features:",
    len(raw_features)
)

print(
    "Selected threshold:",
    DEV_THRESHOLD
)

print("DEV candidate verification: PASSED")


# =================================================
# 3. REUSE EXISTING XGBOOST MLFLOW EXPERIMENT
# =================================================

print("\n=== MLFLOW EXPERIMENT VERIFICATION ===")

client = MlflowClient()

previous_run = client.get_run(

    XGB_RUN_ID

)

experiment_id = (

    previous_run.info.experiment_id

)

experiment = client.get_experiment(

    experiment_id

)

print("Experiment ID:", experiment_id)

print("Experiment name:", experiment.name)

print(

    "Previous XGBoost run ID:",

    XGB_RUN_ID

)

print("Experiment verification: PASSED")


# =================================================
# 4. PREPARE FEATURE CONTRACT
# =================================================

print("\n=== FEATURE CONTRACT ===")

feature_schema = [

    {

        "name": field.name,

        "data_type":
            field.dataType.simpleString(),

        "nullable":
            field.nullable

    }

    for field in cv_test_data.schema.fields

    if field.name in raw_features

]

assert len(feature_schema) == 82

print(

    "Raw feature count:",

    len(raw_features)

)

print(

    "Numeric feature count:",

    len(numeric_features)

)

print(

    "Categorical feature count:",

    len(categorical_features)

)

print("Feature contract: PASSED")


# =================================================
# 5. PREPARE DEV MODEL METADATA
# =================================================

metadata = {

    "model_name":
        DEV_MODEL_NAME,

    "environment":
        "DEV",

    "model_status":
        DEV_MODEL_STATUS,

    "algorithm":
        "SparkXGBClassifier",

    "horizon_months":
        3,

    "selected_threshold":
        DEV_THRESHOLD,

    "threshold_selection":
        "Maximum mean validation F2 across three folds",

    "source_xgboost_run_id":
        XGB_RUN_ID,

    "training_rows":
        8298008,

    "training_positive_records":
        211074,

    "training_start":
        "2024-04-30",

    "training_end":
        "2025-01-31",

    "temporal_folds":
        3,

    "raw_feature_count":
        82,

    "numeric_feature_count":
        78,

    "categorical_feature_count":
        4,

    "numeric_features":
        numeric_features,

    "categorical_features":
        categorical_features,

    "raw_features":
        raw_features,

    "feature_schema":
        feature_schema,

    "feature_table_version":
        31,

    "ground_truth_version":
        3,

    "split_version":
        0,

    "class_weighting":
        "balanced",

    "production_approved":
        False,

    "business_targets_met":
        False,

    "probability_calibrated":
        False,

    "reserved_qa_evaluated":
        False,

    "test_used_for_development_comparison":
        True,

    "batch_input_mode":
        "FEATURE_TABLE",

    "silver_decryption_status":
        "PENDING_APPROVED_UTILITY",

    "limitations": [

        "Business precision and recall targets not met",

        "High false-positive rate",

        "Historical feature availability differences",

        "Temporal cohort distribution changes",

        "Existing hyperparameters reused across folds",

        "Model score is not a calibrated churn probability"

    ]

}


# =================================================
# 6. PREPARE EVALUATION ARTIFACTS
# =================================================

fold_summary = json.loads(

    cv_results_pdf.to_json(
        orient="records"
    )

)

threshold_summary = json.loads(

    cv_common_thresholds.to_json(
        orient="records"
    )

)

test_summary = json.loads(

    pd.DataFrame(

        [cv_test_result]

    ).to_json(
        orient="records"
    )

)[0]

comparison_summary = json.loads(

    final_comparison_pdf.to_json(
        orient="records"
    )

)

print("\n=== METADATA PREPARATION ===")

print("Model configuration: Available")

print("Feature contract: Available")

print("Temporal CV results: Available")

print("Threshold analysis: Available")

print("Development TEST metrics: Available")

print("Final model comparison: Available")

print("Metadata preparation: PASSED")


# =================================================
# 7. CREATE NEW DEV MLFLOW RUN
# =================================================

print("\n=== SAVING DEV MODEL CANDIDATE ===")

with mlflow.start_run(

    experiment_id=experiment_id,

    run_name=DEV_RUN_NAME

) as run:

    DEV_RUN_ID = run.info.run_id

    print(

        "New DEV MLflow Run ID:",

        DEV_RUN_ID

    )


    # =============================================
    # 8. LOG DEV MODEL TAGS
    # =============================================

    mlflow.set_tags({

        "environment":
            "DEV",

        "purpose":
            "dev_batch_scoring_and_functional_qa",

        "model_status":
            DEV_MODEL_STATUS,

        "approval_status":
            "provisional",

        "production_approved":
            "false",

        "reserved_qa_evaluated":
            "false",

        "business_targets_met":
            "false",

        "probability_calibrated":
            "false",

        "source_run_id":
            XGB_RUN_ID,

        "prediction_horizon":
            "3m",

        "model_selection":
            "temporal_cv_f2",

        "batch_input_mode":
            "FEATURE_TABLE",

        "silver_decryption_status":
            "pending_approved_utility"

    })


    # =============================================
    # 9. LOG MODEL PARAMETERS
    # =============================================

    mlflow.log_params({

        "model_name":
            DEV_MODEL_NAME,

        "environment":
            "DEV",

        "horizon_months":
            3,

        "selected_threshold":
            DEV_THRESHOLD,

        "temporal_folds":
            3,

        "training_rows":
            8298008,

        "training_positive_records":
            211074,

        "raw_features":
            82,

        "numeric_features":
            78,

        "categorical_features":
            4,

        "feature_version":
            31,

        "ground_truth_version":
            3,

        "split_version":
            0,

        "class_weighting":
            "balanced",

        "num_workers":
            4,

        "n_estimators":
            200,

        "max_depth":
            5,

        "learning_rate":
            0.10553313644875513,

        "subsample":
            0.6610062356692044,

        "colsample_bytree":
            0.9328174871776966

    })

    print("Parameter logging: PASSED")


    # =============================================
    # 10. LOG TEMPORAL CV AND TEST METRICS
    # =============================================

    mlflow.log_metrics({

        "cv_mean_precision":
            float(cv_selected["mean_precision"]),

        "cv_mean_recall":
            float(cv_selected["mean_recall"]),

        "cv_mean_f2":
            float(cv_selected["mean_f2"]),

        "cv_min_precision":
            float(cv_selected["min_precision"]),

        "cv_min_recall":
            float(cv_selected["min_recall"]),

        "cv_min_f2":
            float(cv_selected["min_f2"]),

        "test_precision":
            float(cv_test_result["precision"]),

        "test_recall":
            float(cv_test_result["recall"]),

        "test_f2":
            float(cv_test_result["f2"]),

        "test_roc_auc":
            float(cv_test_result["roc_auc"]),

        "test_pr_auc":
            float(cv_test_result["pr_auc"]),

        "test_tp":
            float(cv_test_result["tp"]),

        "test_fp":
            float(cv_test_result["fp"]),

        "test_fn":
            float(cv_test_result["fn"]),

        "test_tn":
            float(cv_test_result["tn"])

    })

    print("Metric logging: PASSED")


    # =============================================
    # 11. SAVE MODEL DOCUMENTATION ARTIFACTS
    # =============================================

    mlflow.log_dict(

        metadata,

        "dev_candidate_metadata.json"

    )

    mlflow.log_dict(

        {"folds": fold_summary},

        "temporal_cv_fold_summary.json"

    )

    mlflow.log_dict(

        {"thresholds": threshold_summary},

        "temporal_cv_threshold_summary.json"

    )

    mlflow.log_dict(

        test_summary,

        "development_test_metrics.json"

    )

    mlflow.log_dict(

        {"models": comparison_summary},

        "final_model_comparison.json"

    )

    mlflow.log_dict(

        {"features": CV_MISSING_FEATURES},

        "historical_feature_availability.json"

    )

    mlflow.log_dict(

        {

            "raw_features": raw_features,

            "numeric_features": numeric_features,

            "categorical_features":
                categorical_features,

            "feature_schema": feature_schema

        },

        "dev_feature_contract.json"

    )

    print("Metadata artifact logging: PASSED")


    # =============================================
    # 12. SAVE COMPLETE FITTED DEV PIPELINE
    # =============================================

    print("\n=== SAVING DEV PIPELINE ARTIFACT ===")

    # No registered_model_name is provided.
    #
    # This saves the trained model in MLflow
    # without registering a Unity Catalog model.

    saved_model_info = mlflow.spark.log_model(

        spark_model=cv_final_model,

        artifact_path=DEV_ARTIFACT_NAME

    )

    DEV_MODEL_URI = saved_model_info.model_uri

    print("DEV pipeline saved successfully")

    print(

        "DEV Model URI:",

        DEV_MODEL_URI

    )


    # =============================================
    # 13. SAVE DEV BATCH SCORING CONTRACT
    # =============================================

    dev_scoring_contract = {

        "environment":
            "DEV",

        "model_name":
            DEV_MODEL_NAME,

        "model_status":
            DEV_MODEL_STATUS,

        "run_id":
            DEV_RUN_ID,

        "model_uri":
            DEV_MODEL_URI,

        "threshold":
            DEV_THRESHOLD,

        "horizon_months":
            3,

        "raw_feature_count":
            82,

        "batch_input_mode":
            "FEATURE_TABLE",

        "ground_truth_required_for_scoring":
            False,

        "class_weight_required_for_scoring":
            False,

        "silver_decryption_status":
            "PENDING_APPROVED_UTILITY",

        "reserved_qa_evaluated":
            False,

        "production_approved":
            False

    }

    mlflow.log_dict(

        dev_scoring_contract,

        "dev_scoring_contract.json"

    )

    print("DEV scoring contract saved")


    # =============================================
    # 14. RELOAD THE SAVED DEV MODEL
    # =============================================

    print("\n=== DEV MODEL RELOAD VERIFICATION ===")

    dev_saved_pipeline = mlflow.spark.load_model(

        DEV_MODEL_URI

    )

    print(

        "Reloaded pipeline stages:",

        len(dev_saved_pipeline.stages)

    )

    assert (

        len(dev_saved_pipeline.stages)

        ==

        len(cv_final_model.stages)

    ), "Pipeline stage count mismatch"

    for i, stage in enumerate(
        dev_saved_pipeline.stages
    ):

        print(

            i,

            type(stage).__name__

        )

    print("DEV model reload: PASSED")


    # =============================================
    # 15. LABEL-FREE BATCH INFERENCE SMOKE TEST
    # =============================================

    print("\n=== LABEL-FREE INFERENCE TEST ===")

    # Use previously evaluated development records.
    # Do not provide ground truth or class weights.

    smoke_input = (

        cv_test_data

        .select(

            "account_id",

            "as_of_date",

            *raw_features

        )

        .limit(100)

        .persist(

            StorageLevel.MEMORY_AND_DISK

        )

    )

    try:

        assert smoke_input.count() == 100

        assert "_cv_label" not in smoke_input.columns

        assert "class_weight" not in smoke_input.columns

        # In-memory model predictions

        memory_scores = (

            cv_final_model.transform(

                smoke_input

            )

            .select(

                "account_id",

                "as_of_date",

                vector_to_array(

                    F.col("probability")

                )[1].alias("original_score")

            )

        )

        # Persisted and reloaded model predictions

        saved_scores = (

            dev_saved_pipeline.transform(

                smoke_input

            )

            .select(

                "account_id",

                "as_of_date",

                vector_to_array(

                    F.col("probability")

                )[1].alias("reloaded_score")

            )

        )

        # Verify reproduction of model scores.

        reproduction = (

            memory_scores.join(

                saved_scores,

                [

                    "account_id",

                    "as_of_date"

                ],

                "inner"

            )

            .agg(

                F.count("*").alias("rows"),

                F.sum(

                    F.when(

                        F.col("original_score").isNull()

                        | F.col("reloaded_score").isNull()

                        | F.isnan(
                            F.col("original_score")
                        )

                        | F.isnan(
                            F.col("reloaded_score")
                        )

                        | (
                            F.col("reloaded_score") < 0
                        )

                        | (
                            F.col("reloaded_score") > 1
                        ),

                        1

                    ).otherwise(0)

                ).alias("invalid_scores"),

                F.max(

                    F.abs(

                        F.col("original_score")

                        -

                        F.col("reloaded_score")

                    )

                ).alias("max_score_difference"),

                F.sum(

                    F.when(

                        (

                            F.col("original_score")
                            >= DEV_THRESHOLD

                        )

                        !=

                        (

                            F.col("reloaded_score")
                            >= DEV_THRESHOLD

                        ),

                        1

                    ).otherwise(0)

                ).alias("prediction_mismatches")

            )

            .first()

            .asDict()

        )

        print(reproduction)


        # =========================================
        # 16. VERIFY MODEL REPRODUCTION
        # =========================================

        assert reproduction["rows"] == 100

        assert reproduction["invalid_scores"] == 0

        assert (

            reproduction["max_score_difference"]

            <= 0.000001

        ), "Reloaded model scores do not match"

        assert (

            reproduction["prediction_mismatches"]

            == 0

        ), "Reloaded model predictions do not match"

        mlflow.log_dict(

            reproduction,

            "dev_model_reload_verification.json"

        )

        mlflow.set_tag(

            "artifact_verification",

            "PASSED"

        )

        mlflow.set_tag(

            "label_free_inference",

            "PASSED"

        )

        print("Label-free inference: PASSED")

        print("Model reproduction: PASSED")

        print("DEV batch inference smoke test: PASSED")

    finally:

        if smoke_input is not None:

            smoke_input.unpersist()


# =================================================
# 17. VERIFY COMPLETED MLFLOW RUN
# =================================================

print("\n=== FINAL MLFLOW RUN VERIFICATION ===")

saved_run = client.get_run(

    DEV_RUN_ID

)

assert saved_run.info.status == "FINISHED"

assert (

    saved_run.data.tags.get(

        "artifact_verification"

    )

    == "PASSED"

)

assert (

    saved_run.data.tags.get(

        "label_free_inference"

    )

    == "PASSED"

)

assert (

    saved_run.data.tags.get(

        "environment"

    )

    == "DEV"

)

print("MLflow run status:", saved_run.info.status)

print("Final run verification: PASSED")


# =================================================
# 18. FINAL DEV MODEL SUMMARY
# =================================================

print("\n" + "=" * 70)

print("DEV MODEL CANDIDATE SAVE COMPLETED")

print("Environment: DEV")

print("Model name:", DEV_MODEL_NAME)

print("Run name:", DEV_RUN_NAME)

print("Model status:", DEV_MODEL_STATUS)

print("MLflow experiment ID:", experiment_id)

print("DEV MLflow Run ID:", DEV_RUN_ID)

print("DEV Model URI:", DEV_MODEL_URI)

print("Prediction horizon: 3 months")

print("Selected threshold:", DEV_THRESHOLD)

print("Raw features: 82")

print("Numeric features: 78")

print("Categorical features: 4")

print("Model reload verification: PASSED")

print("Label-free batch inference: PASSED")

print("Model reproduction: PASSED")

print("Models retrained: 0")

print("New MLflow runs created: 1")

print("Unity Catalog models registered: 0")

print("Delta tables modified: 0")

print("Ground truth modified: No")

print("Reserved QA evaluated: No")

print("Production approved: No")

print(

    "Silver decryption integration:",

    "PENDING_APPROVED_UTILITY"

)

print("=" * 70)

print(

    "Runtime (minutes):",

    round(

        (

            time.time() - start_time

        ) / 60,

        2

    )

)
