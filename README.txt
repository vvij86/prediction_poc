%sql
DESCRIBE TABLE
mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_money_inflow;


%sql
DESCRIBE TABLE
mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow;


%sql
WITH landing AS (
    SELECT column_name, full_data_type
    FROM mer_wealth_dev.information_schema.columns
    WHERE table_schema = 'mer_wealth_landing_edge'
      AND table_name = 'mscs_mrt_account_money_inflow'
),
normalized AS (
    SELECT column_name, full_data_type
    FROM mer_wealth_dev.information_schema.columns
    WHERE table_schema = 'mer_wealth_normalized'
      AND table_name = 'mscs_mrt_account_money_inflow'
)
SELECT
    COALESCE(l.column_name, n.column_name) AS column_name,
    l.full_data_type AS landing_type,
    n.full_data_type AS normalized_type,
    CASE
        WHEN l.column_name IS NULL THEN 'NORMALIZED_ONLY'
        WHEN n.column_name IS NULL THEN 'LANDING_ONLY'
        WHEN l.full_data_type = n.full_data_type THEN 'MATCH'
        ELSE 'TYPE_DIFFERENCE'
    END AS comparison_status
FROM landing l
FULL OUTER JOIN normalized n
    ON LOWER(l.column_name) = LOWER(n.column_name)
ORDER BY comparison_status, column_name;






%sql
SELECT
    'LANDING' AS source_layer,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    COUNT(accountID) AS non_null_account_ids
FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_money_inflow

UNION ALL

SELECT
    'NORMALIZED' AS source_layer,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    COUNT(accountID) AS non_null_account_ids
FROM mer_wealth_dev.mer_wealth_normalized.mscs_mrt_account_money_inflow;






