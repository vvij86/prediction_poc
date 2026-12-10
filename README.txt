DECLARE @AsOfDate DATE = '2024-04-30';

WITH age_check AS (
    SELECT
        memberAgeAtJoin +
        DATEDIFF(YEAR, fundJoinDate, @AsOfDate)
        - CASE WHEN DATEADD(YEAR,
            DATEDIFF(YEAR, fundJoinDate, @AsOfDate),
            fundJoinDate) > @AsOfDate
          THEN 1 ELSE 0 END AS derived_age,

        DATEDIFF(YEAR, dateOfBirth, @AsOfDate)
        - CASE WHEN DATEADD(YEAR,
            DATEDIFF(YEAR, dateOfBirth, @AsOfDate),
            dateOfBirth) > @AsOfDate
          THEN 1 ELSE 0 END AS actual_age

    FROM edgeSource.accountSummary
    WHERE fundJoinDate <= @AsOfDate
      AND dateOfBirth IS NOT NULL
      AND memberAgeAtJoin IS NOT NULL
)
SELECT
    COUNT(*) AS total_records,
    SUM(CASE WHEN derived_age = actual_age
        THEN 1 ELSE 0 END) AS exact_matches,
    SUM(CASE WHEN ABS(derived_age - actual_age) = 1
        THEN 1 ELSE 0 END) AS one_year_difference,
    SUM(CASE WHEN ABS(derived_age - actual_age) > 1
        THEN 1 ELSE 0 END) AS more_than_one_year
FROM age_check;
