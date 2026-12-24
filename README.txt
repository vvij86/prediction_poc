study = optuna.create_study(
    direction="maximize",
    sampler=optuna.samplers.TPESampler(
        seed=42,
        n_startup_trials=5
    )
)

study.optimize(
    objective,
    n_trials=1,
    n_jobs=1,
    gc_after_trial=True
)

print("Best parameters:", study.best_params)
print("Best metrics:", study.best_trial.user_attrs)
