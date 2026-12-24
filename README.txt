import optuna
import xgboost as xgb
import mlflow
import tempfile
import os

from sklearn.datasets import make_classification
from sklearn.model_selection import train_test_split
from sklearn.metrics import average_precision_score

def optuna_smoke_test():

    X, y = make_classification(
        n_samples=5000,
        n_features=20,
        weights=[0.95, 0.05],
        random_state=42
    )

    Xt, Xv, yt, yv = train_test_split(
        X, y, test_size=0.2,
        stratify=y, random_state=42
    )

    def objective(trial):

        model = xgb.XGBClassifier(
            max_depth=trial.suggest_int("max_depth", 3, 6),
            learning_rate=trial.suggest_float(
                "learning_rate", 0.01, 0.15
            ),
            n_estimators=50,
            tree_method="hist",
            eval_metric="aucpr",
            early_stopping_rounds=5,
            n_jobs=2,
            random_state=42
        )

        model.fit(
            Xt, yt,
            eval_set=[(Xv, yv)],
            verbose=False
        )

        probs = model.predict_proba(Xv)[:, 1]
        score = average_precision_score(yv, probs)

        with mlflow.start_run(
            run_name=f"optuna_smoke_trial_{trial.number}",
            nested=mlflow.active_run() is not None
        ):
            mlflow.set_tag("purpose", "synthetic_smoke_test")
            mlflow.log_params(trial.params)
            mlflow.log_metric("average_precision", score)
            mlflow.log_metric(
                "best_iteration", model.best_iteration
            )

            with tempfile.TemporaryDirectory() as tmp:
                path = os.path.join(tmp, "model.json")
                model.save_model(path)
                restored = xgb.XGBClassifier()
                restored.load_model(path)
                restored.predict_proba(Xv)
                mlflow.log_artifact(path)

        return score

    study = optuna.create_study(
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=42)
    )

    study.optimize(objective, n_trials=2, n_jobs=1)

    print("SMOKE TEST PASSED")
    print("Best parameters:", study.best_params)
    print("Best score:", study.best_value)

optuna_smoke_test()
