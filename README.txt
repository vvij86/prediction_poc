%sql
SELECT
    'LANDING' AS source_layer,
    MIN(inflowDateReceived) AS earliest_date,
    MAX(inflowDateReceived) AS latest_date,
    COUNT(*) AS total_rows,
    COUNT_IF(inflowDateReceived IS NULL) AS null_dates,
    COUNT_IF(
        inflowDateReceived > DATE '2025-10-31'
    ) AS rows_after_snapshot
FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_money_inflow

UNION ALL

SELECT
    'NORMALIZED' AS source_layer,
    MIN(inflowDateReceived) AS earliest_date,
    MAX(inflowDateReceived) AS latest_date,
    COUNT(*) AS total_rows,
    COUNT_IF(inflowDateReceived IS NULL) AS null_dates,
    COUNT_IF(
        inflowDateReceived > DATE '2025-10-31'
    ) AS rows_after_snapshot
FROM mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow;






%sql
WITH source_data AS (

    SELECT
        'LANDING' AS source_layer,
        accountID,
        inflowDateReceived,
        inflowAmount
    FROM mer_wealth_dev.mer_wealth_landing_edge
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'

    UNION ALL

    SELECT
        'NORMALIZED' AS source_layer,
        accountID,
        inflowDateReceived,
        inflowAmount
    FROM mer_wealth_dev.mer_wealth_normalized
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'
),
windows AS (
    SELECT * FROM VALUES
        ('RECENT_90D', DATE '2025-08-03', DATE '2025-10-31'),
        ('PRIOR_90D', DATE '2025-05-05', DATE '2025-08-02'),
        ('CURRENT_12M', DATE '2024-11-01', DATE '2025-10-31'),
        ('PRIOR_12M', DATE '2023-11-01', DATE '2024-10-31'),
        ('FULL_24M', DATE '2023-11-01', DATE '2025-10-31')
    AS w(window_name, start_date, end_date)
)
SELECT
    w.window_name,
    s.source_layer,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT s.accountID) AS distinct_accounts,
    SUM(s.inflowAmount) AS total_inflow_amount,
    COUNT_IF(s.inflowAmount IS NULL) AS null_amounts,
    COUNT_IF(s.inflowAmount < 0) AS negative_amount_rows,
    COUNT_IF(s.inflowAmount = 0) AS zero_amount_rows
FROM source_data s
JOIN windows w
    ON s.inflowDateReceived
       BETWEEN w.start_date AND w.end_date
GROUP BY
    w.window_name,
    s.source_layer
ORDER BY
    w.window_name,
    s.source_layer;







%sql
WITH landing AS (
    SELECT
        TRUNC(inflowDateReceived, 'MM') AS month,
        COUNT(*) AS row_count,
        COUNT(DISTINCT accountID) AS account_count,
        SUM(inflowAmount) AS total_amount
    FROM mer_wealth_dev.mer_wealth_landing_edge
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'
    GROUP BY TRUNC(inflowDateReceived, 'MM')
),
normalized AS (
    SELECT
        TRUNC(inflowDateReceived, 'MM') AS month,
        COUNT(*) AS row_count,
        COUNT(DISTINCT accountID) AS account_count,
        SUM(inflowAmount) AS total_amount
    FROM mer_wealth_dev.mer_wealth_normalized
        .mscs_mrt_account_money_inflow
    WHERE inflowDateReceived BETWEEN
        DATE '2023-11-01' AND DATE '2025-10-31'
    GROUP BY TRUNC(inflowDateReceived, 'MM')
)
SELECT
    COALESCE(l.month, n.month) AS month,
    l.row_count AS landing_rows,
    n.row_count AS normalized_rows,
    COALESCE(l.row_count, 0)
        - COALESCE(n.row_count, 0) AS row_difference,
    l.account_count AS landing_accounts,
    n.account_count AS normalized_accounts,
    l.total_amount AS landing_amount,
    n.total_amount AS normalized_amount,
    l.total_amount - n.total_amount AS amount_difference
FROM landing l
FULL OUTER JOIN normalized n
    ON l.month = n.month
ORDER BY month;
    
