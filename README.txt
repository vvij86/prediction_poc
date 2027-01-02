%sql
WITH source_data AS (

    SELECT
        'LANDING' AS source_layer,
        accountID,
        fundId,
        sequenceNo,
        inflowDateReceived,
        inflowAmount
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
        sequenceNo,
        inflowDateReceived,
        inflowAmount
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
        inflowDateReceived,
        inflowAmount,
        COUNT_IF(source_layer = 'LANDING')
            AS landing_count,
        COUNT_IF(source_layer = 'NORMALIZED')
            AS normalized_count
    FROM source_data
    GROUP BY
        accountID,
        fundId,
        sequenceNo,
        inflowDateReceived,
        inflowAmount
)
SELECT
    SUM(landing_count) AS landing_rows,
    SUM(normalized_count) AS normalized_rows,

    COUNT_IF(
        landing_count > 1
    ) AS landing_duplicate_groups,

    COUNT_IF(
        normalized_count > 1
    ) AS normalized_duplicate_groups,

    COUNT_IF(
        landing_count <> normalized_count
    ) AS mismatched_groups,

    COUNT_IF(
        landing_count > 0 AND normalized_count = 0
    ) AS landing_only_keys,

    COUNT_IF(
        normalized_count > 0 AND landing_count = 0
    ) AS normalized_only_keys,

    COUNT_IF(
        landing_count = 1 AND normalized_count = 1
    ) AS one_to_one_keys,

    MAX(landing_count) AS max_landing_multiplicity,

    MAX(normalized_count) AS max_normalized_multiplicity

FROM key_counts;
