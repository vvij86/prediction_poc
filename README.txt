SELECT TOP (30)
    CAST(exitDateRecorded AS DATE) AS recorded_exit_date,

    COUNT_BIG(*) AS source_records,

    COUNT(DISTINCT accountID) AS distinct_accounts,

    SUM(CASE
        WHEN CAST(exitDate AS DATE)
          <> CAST(exitDateRecorded AS DATE)
        THEN 1 ELSE 0
    END) AS different_exit_date_count,

    SUM(CASE
        WHEN exitDate IS NULL
        THEN 1 ELSE 0
    END) AS null_exit_date_count

FROM edgeSource.accountSummary

WHERE exitType = 'Exit'

AND (
       (exitDateRecorded >= '2025-04-01'
        AND exitDateRecorded < '2025-05-01')

    OR (exitDateRecorded >= '2025-07-01'
        AND exitDateRecorded < '2025-08-01')
)

GROUP BY CAST(exitDateRecorded AS DATE)

ORDER BY distinct_accounts DESC;
