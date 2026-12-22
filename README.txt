import time
import tempfile
import os
import numpy as np
import pandas as pd

from catboost import CatBoostClassifier
from sklearn.datasets import make_classification
from sklearn.model_selection import train_test_split
from sklearn.metrics import (
    roc_auc_score,
    average_precision_score,
    accuracy_score,
    precision_score,
    recall_score,
    f1_score
)

# Generate synthetic classification data
X, y = make_classification(
    n_samples=10000,
    n_features=80,
    n_informative=20,
    weights=[0.97, 0.03],
    random_state=42
)

X = pd.DataFrame(
    X,
    columns=[f"feature_{i}" for i in range(80)]
)

# Add a categorical feature
X["benefit_type"] = np.where(
    X["feature_0"] > 0, "Super", "Pension"
)

X_train, X_val, y_train, y_val = train_test_split(
    X,
    y,
    test_size=0.2,
    stratify=y,
    random_state=42
)

model = CatBoostClassifier(
    iterations=100,
    depth=6,
    learning_rate=0.1,
    loss_function="Logloss",
    eval_metric="AUC",
    auto_class_weights="Balanced",
    cat_features=["benefit_type"],
    task_type="CPU",
    thread_count=2,
    random_seed=42,
    verbose=False,
    allow_writing_files=False
)

start = time.perf_counter()

model.fit(X_train, y_train)

training_time = time.perf_counter() - start

start = time.perf_counter()

probabilities = model.predict_proba(X_val)[:, 1]
predictions = (probabilities >= 0.5).astype(int)

scoring_time = time.perf_counter() - start

# Evaluate model
print("CatBoost synthetic smoke test")
print("-" * 40)

print("Training records:", len(X_train))
print("Validation records:", len(X_val))
print("ROC-AUC:", roc_auc_score(y_val, probabilities))
print("PR-AUC (AP):", average_precision_score(y_val, probabilities))
print("Accuracy:", accuracy_score(y_val, predictions))
print("Precision:", precision_score(y_val, predictions, zero_division=0))
print("Recall:", recall_score(y_val, predictions))
print("F1:", f1_score(y_val, predictions))

print("Training time (seconds):", round(training_time, 2))
print("Scoring time (seconds):", round(scoring_time, 2))

# Verify model persistence and reload
with tempfile.TemporaryDirectory() as tmpdir:
    model_path = os.path.join(tmpdir, "catboost_model.cbm")

    model.save_model(model_path)

    reloaded_model = CatBoostClassifier()
    reloaded_model.load_model(model_path)

    reloaded_probabilities = reloaded_model.predict_proba(
        X_val
    )[:, 1]

    max_difference = np.max(
        np.abs(probabilities - reloaded_probabilities)
    )

    print("Reload score difference:", max_difference)

    assert max_difference < 1e-6, "Model reload verification failed"

print("CatBoost smoke test completed successfully")
