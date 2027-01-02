%sql
WITH source_data AS (

    SELECT
        'LANDING' AS source_layer,
        accountID,
        fundId,
        sequenceNo
    FROM mer_wealth_dev.mer_wealth_landing_edge
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'
      AND inflowAmount <> 0

    UNION ALL

    SELECT
        'NORMALIZED' AS source_layer,
        accountID,
        fundId,
        sequenceNo
    FROM mer_wealth_dev.mer_wealth_normalized
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'
      AND inflowAmount <> 0
),
key_counts AS (
    SELECT
        accountID,
        fundId,
        sequenceNo,
        COUNT_IF(source_layer = 'LANDING')
            AS landing_count,
        COUNT_IF(source_layer = 'NORMALIZED')
            AS normalized_count
    FROM source_data
    GROUP BY
        accountID,
        fundId,
        sequenceNo
)
SELECT
    SUM(landing_count) AS landing_rows,
    SUM(normalized_count) AS normalized_rows,

    COUNT_IF(
        landing_count > 1
    ) AS landing_duplicate_key_groups,

    COUNT_IF(
        normalized_count > 1
    ) AS normalized_duplicate_key_groups,

    SUM(
        CASE WHEN accountID IS NULL
               OR fundId IS NULL
               OR sequenceNo IS NULL
             THEN landing_count ELSE 0 END
    ) AS landing_null_key_rows,

    SUM(
        CASE WHEN accountID IS NULL
               OR fundId IS NULL
               OR sequenceNo IS NULL
             THEN normalized_count ELSE 0 END
    ) AS normalized_null_key_rows,

    COUNT_IF(
        landing_count > 0 AND normalized_count = 0
    ) AS landing_only_keys,

    COUNT_IF(
        normalized_count > 0 AND landing_count = 0
    ) AS normalized_only_keys,

    COUNT_IF(
        landing_count = 1
        AND normalized_count = 1
        AND accountID IS NOT NULL
        AND fundId IS NOT NULL
        AND sequenceNo IS NOT NULL
    ) AS one_to_one_non_null_keys

FROM key_counts;
