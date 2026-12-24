print("Train weight:", "class_weight" in train.columns)
print("Validation weight:", "class_weight" in validation.columns)

train_cols = keys + [
    target, split, "features", "label", "class_weight"
]

val_cols = keys + [
    target, split, "features", "label"
]

# Reuse the existing prepared training dataset
if "opt_train" not in globals():
    opt_train = opt_preprocessor.transform(train).select(
        *train_cols
    ).persist(StorageLevel.DISK_ONLY)

assert "class_weight" in opt_train.columns

# Validation does not require class weights
opt_validation = opt_preprocessor.transform(
    validation
).select(*val_cols).persist(StorageLevel.DISK_ONLY)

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
