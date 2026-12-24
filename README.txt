previous_trial = study.best_trial

best_row = results.loc[results["f2"].idxmax()]

total_negative = (
    opt_best["metrics"]["tn"] +
    opt_best["metrics"]["fp"]
)

for k in ["threshold", "precision", "recall", "f2"]:
    opt_best["metrics"][k] = float(best_row[k])

for k in ["tp", "fp", "fn"]:
    opt_best["metrics"][k] = int(best_row[k])

opt_best["metrics"]["tn"] = (
    total_negative - int(best_row["fp"])
)

opt_best["metrics"]["precision_target_met"] = int(
    best_row["precision"] >= MIN_PRECISION
)

opt_best["score"] = float(best_row["f2"])

study_f2 = optuna.create_study(
    direction="maximize",
    sampler=optuna.samplers.TPESampler(
        seed=43,
        n_startup_trials=3
    )
)

study_f2.add_trial(
    optuna.trial.create_trial(
        params=previous_trial.params,
        distributions=previous_trial.distributions,
        value=opt_best["score"],
        user_attrs={
            **opt_best["metrics"],
            "source_run_id": previous_trial.user_attrs["run_id"]
        }
    )
)

study_f2.optimize(
    objective,
    n_trials=4,
    n_jobs=1,
    gc_after_trial=True
)

print("Best parameters:", study_f2.best_params)
print("Best metrics:", study_f2.best_trial.user_attrs)

display(study_f2.trials_dataframe())
