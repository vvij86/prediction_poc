from optuna.trial import TrialState

# Lightweight Spark connectivity check
print(spark.range(1000, numPartitions=4).count())

failed_trials = [
    t for t in study_f2.trials
    if t.state == TrialState.FAIL
]

assert failed_trials, "No failed trial found"

failed_trial = failed_trials[-1]

print("Retrying:", failed_trial.params)

study_f2.enqueue_trial(failed_trial.params)

study_f2.optimize(
    objective,
    n_trials=1,
    n_jobs=1,
    gc_after_trial=True
)

print("Best parameters:", study_f2.best_params)
print("Best metrics:", study_f2.best_trial.user_attrs)
