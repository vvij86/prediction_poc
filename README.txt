from ml_mscs_mrt_decision_tree_model import (
    DecisionTreeModelConfig,
    train_preliminary_decision_tree
)

from ml_mscs_mrt_baseline_model import (
    build_model_comparison_dataframe,
    get_experiment_summary_dataframe
)

dt_config = DecisionTreeModelConfig(
    random_seed=42,
    max_depth=8,
    max_bins=64,
    min_instances_per_node=100,
    min_info_gain=0.0
)

print(dt_config)
