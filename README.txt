%sql
SELECT
    split_type,
    COUNT(DISTINCT as_of_date) AS snapshot_count,
    COUNT(*) AS row_count
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_temporal_split_assignment_1m_2m_3m
GROUP BY split_type
ORDER BY split_type;
