DECLARE @Today DATE = CAST(GETDATE() AS DATE);
DECLARE @SnapshotDate DATE = '2024-04-30';

SELECT
    COUNT(*) AS total_records,

    SUM(CASE WHEN currentAge IS NULL
        THEN 1 ELSE 0 END) AS null_age_count,

    SUM(CASE WHEN currentAge =
        DATEDIFF(YEAR, dateOfBirth, @Today)
        - CASE WHEN DATEADD(YEAR,
            DATEDIFF(YEAR, dateOfBirth, @Today),
            dateOfBirth) > @Today
          THEN 1 ELSE 0 END
        THEN 1 ELSE 0 END) AS current_age_matches,

    SUM(CASE WHEN currentAge =
        DATEDIFF(YEAR, dateOfBirth, @SnapshotDate)
        - CASE WHEN DATEADD(YEAR,
            DATEDIFF(YEAR, dateOfBirth, @SnapshotDate),
            dateOfBirth) > @SnapshotDate
          THEN 1 ELSE 0 END
        THEN 1 ELSE 0 END) AS historical_age_matches

FROM edgeSource.accountSummary;
