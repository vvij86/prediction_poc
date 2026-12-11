SELECT
    memberSource,
    COUNT(*) AS record_count
FROM edgeSource.AccountSummary
GROUP BY memberSource
ORDER BY record_count DESC;
