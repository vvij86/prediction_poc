# Verify validation population using confusion matrix

tp = int(metrics["confusion_tp"])
tn = int(metrics["confusion_tn"])
fp = int(metrics["confusion_fp"])
fn = int(metrics["confusion_fn"])

validation_row_count = tp + tn + fp + fn

validation_positive_count = tp + fn

assert validation_row_count == 1750292

assert validation_positive_count == 67610

print("Validation rows:", validation_row_count)
print("Actual churn:", validation_positive_count)
