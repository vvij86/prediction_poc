
from ml_mscs_mrt_web_engagement_features import (
    run_web_engagement_smoke_test
)

smoke_df = run_web_engagement_smoke_test(
    spark,
    as_of_date="2025-05-31"
)

display(smoke_df.limit(20))
