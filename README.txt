%sql
SELECT
    table_schema,
    table_name,
    ordinal_position,
    column_name,
    data_type
FROM mer_wealth_dev.information_schema.columns
WHERE table_schema = 'mer_wealth_landing_edge'
  AND LOWER(table_name) LIKE '%investment%'
ORDER BY
    table_name,
    ordinal_position;




%sql
SELECT
    column_name,
    data_type
FROM mer_wealth_dev.information_schema.columns
WHERE table_schema = 'mer_wealth_mra_mlops'
  AND table_name = 'member_retention_features_v2'
  AND (
       LOWER(column_name) LIKE '%fum%'
    OR LOWER(column_name) LIKE '%balance%'
    OR LOWER(column_name) LIKE '%valuation%'
    OR LOWER(column_name) LIKE '%investment%'
    OR LOWER(column_name) LIKE '%account_id%'
    OR LOWER(column_name) LIKE '%accountid%'
    OR LOWER(column_name) LIKE '%as_of_date%'
  )
ORDER BY ordinal_position;




