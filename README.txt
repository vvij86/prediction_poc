%sql
WITH source_data AS (

    SELECT
        'LANDING' AS source_layer,
        accountID,
        fundId,
        inflowDateReceived,
        inflowAmount,
        inflowDescription,
        inflowInternalTransferFlag,
        inflowRolloverType,
        inflowTakeonTransferFlag
    FROM mer_wealth_dev.mer_wealth_landing_edge
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'

    UNION ALL

    SELECT
        'NORMALIZED' AS source_layer,
        accountID,
        fundId,
        inflowDateReceived,
        inflowAmount,
        inflowDescription,
        inflowInternalTransferFlag,
        inflowRolloverType,
        inflowTakeonTransferFlag
    FROM mer_wealth_dev.mer_wealth_normalized
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'
),
comparison AS (
    SELECT
        accountID,
        fundId,
        inflowDateReceived,
        inflowAmount,
        inflowDescription,
        inflowInternalTransferFlag,
        inflowRolloverType,
        inflowTakeonTransferFlag,
        COUNT_IF(source_layer = 'LANDING')
            AS landing_count,
        COUNT_IF(source_layer = 'NORMALIZED')
            AS normalized_count
    FROM source_data
    GROUP BY
        accountID,
        fundId,
        inflowDateReceived,
        inflowAmount,
        inflowDescription,
        inflowInternalTransferFlag,
        inflowRolloverType,
        inflowTakeonTransferFlag
)
SELECT
    CASE
        WHEN inflowAmount IS NULL THEN 'NULL_AMOUNT'
        WHEN inflowAmount = 0 THEN 'ZERO_AMOUNT'
        ELSE 'NON_ZERO_AMOUNT'
    END AS amount_category,

    SUM(landing_count) AS landing_rows,

    SUM(normalized_count) AS normalized_rows,

    COUNT_IF(
        landing_count <> normalized_count
    ) AS mismatched_groups,

    SUM(
        GREATEST(landing_count - normalized_count, 0)
    ) AS excess_landing_rows,

    SUM(
        GREATEST(normalized_count - landing_count, 0)
    ) AS excess_normalized_rows

FROM comparison
GROUP BY 1
ORDER BY 1;
