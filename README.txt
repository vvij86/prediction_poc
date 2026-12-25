SELECT
    YEAR(exitDateRecorded) AS exit_year,
    MONTH(exitDateRecorded) AS exit_month,
    exitType,
    COUNT_BIG(*) AS source_records,
    COUNT(DISTINCT accountID) AS distinct_accounts

FROM edgeSource.accountSummary

WHERE exitDateRecorded >= '2025-01-01'
  AND exitDateRecorded < '2025-10-01'

GROUP BY
    YEAR(exitDateRecorded),
    MONTH(exitDateRecorded),
    exitType

ORDER BY
    exit_year,
    exit_month,
    distinct_accounts DESC;
