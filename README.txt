%sql
WITH boundaries AS (
    SELECT
        MAX(CASE WHEN split_type = 'TRAIN'
            THEN ADD_MONTHS(as_of_date, 6)
        END) AS train_outcome_end,

        MIN(CASE WHEN split_type = 'VALIDATION'
            THEN as_of_date
        END) AS validation_start,

        MAX(CASE WHEN split_type = 'VALIDATION'
            THEN ADD_MONTHS(as_of_date, 6)
        END) AS validation_outcome_end,

        MIN(CASE WHEN split_type = 'TEST'
            THEN as_of_date
        END) AS test_start

    FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_6month_snapshot_start_apr2024
)
SELECT *,
    CASE WHEN train_outcome_end < validation_start
         THEN 'PASS' ELSE 'FAIL'
    END AS train_validation_check,

    CASE WHEN validation_outcome_end < test_start
         THEN 'PASS' ELSE 'FAIL'
    END AS validation_test_check
FROM boundaries;
