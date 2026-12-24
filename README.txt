from pyspark.ml import Pipeline
from pyspark.sql import functions as F, types as T
from pyspark import StorageLevel

h = train_multi_horizon_tree_model.__globals__

bc = cfg.baseline
x = cfg.xgboost

assert bc.horizon_months == 3
assert not bc.smoke_test
assert bc.class_weighting == "balanced"

# Load existing datasets and preserve temporal split
joined, inventory, approved, versions = (
    h["_load_multi_horizon_baseline_inputs"](spark, bc)
)

train, validation = h["_split_train_validation"](joined)

# Class weights from training data only
weights = h["_compute_class_weights"](train)

# Existing feature selection logic
selection_train = train

for f in train.schema.fields:
    if f.name in approved and isinstance(
        f.dataType, (T.FloatType, T.DoubleType)
    ):
        selection_train = selection_train.withColumn(
            f.name,
            F.when(F.isnan(F.col(f.name)), None)
             .otherwise(F.col(f.name))
        )

keys = list(h["KEY_COLUMNS"])
target = h["TARGET_COLUMN"]
split = h["SPLIT_COLUMN"]

resolution = h["_resolve_feature_columns"](
    joined.select(*keys, target, split, *approved),
    selection_train
)

types = h["_split_feature_types"](
    train, list(resolution["final_features"])
)

numeric = types["numeric"]
categorical = types["categorical"]
used = sorted(numeric + categorical)

assert used, "No usable reviewed features"

train = train.select(*keys, target, split, *used)
validation = validation.select(*keys, target, split, *used)

train, validation = h["_prepare_label_and_weight"](
    train, validation, weights
)

# Reuse existing preprocessing stages
stage, categorical_inputs = h["_make_input_stage"](
    numeric, categorical,
    {f.name: f.dataType for f in train.schema.fields}
)

indicators = [f"{n}__missing_ind" for n in numeric]

workers = h["_resolve_num_workers"](
    spark, x.num_workers, x.max_tasks_per_worker
)

prep, estimator, prep_info, params = (
    h["_build_xgboost_pipeline"](
        numeric, categorical_inputs, indicators,
        bc.classification_threshold, "binary:logistic",
        x.n_estimators, x.max_depth, x.learning_rate,
        x.subsample, x.colsample_bytree,
        x.tree_method, x.random_state,
        workers["resolved_num_workers"]
    )
)

stages = prep.getStages() if isinstance(
    prep, Pipeline
) else list(prep)

opt_preprocessor = Pipeline(
    stages=[stage, *stages]
).fit(train)

# Persist transformed data for repeated tuning trials
cols = keys + [target, split, "features",
               "label", "class_weight"]

opt_train = opt_preprocessor.transform(train).select(
    *cols
).persist(StorageLevel.DISK_ONLY)

opt_validation = opt_preprocessor.transform(
    validation
).select(*cols).persist(StorageLevel.DISK_ONLY)

train_counts = opt_train.groupBy("label").count().collect()
val_counts = opt_validation.groupBy("label").count().collect()

assert len(train_counts) == 2
assert len(val_counts) == 2

print("DATA PREPARATION COMPLETED")
print("TRAIN:", train_counts)
print("VALIDATION:", val_counts)
print("Features:", len(used))
print("Workers:", workers)
print("Table versions:", versions)
