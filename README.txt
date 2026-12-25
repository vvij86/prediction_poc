SELECT
    COUNT_BIG(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    MIN(callDate) AS earliest_call_date,
    MAX(callDate) AS latest_call_date,
    COUNT_BIG(*) - COUNT_BIG(callDate) AS null_call_dates,
    COUNT_BIG(*) - COUNT_BIG(inquiryCode) AS null_inquiry_codes,
    COUNT_BIG(*) - COUNT_BIG(inquiryDescription) AS null_descriptions
FROM edgeSource.accountEngagementHelpline;







SELECT
    YEAR(callDate) AS call_year,
    MONTH(callDate) AS call_month,

    COUNT_BIG(*) AS total_records,

    COUNT(DISTINCT accountID) AS distinct_accounts,

    SUM(CAST(CASE
        WHEN inquiryCode IS NOT NULL
         AND inquiryDescription IS NOT NULL
        THEN 1 ELSE 0
    END AS BIGINT)) AS valid_feature_records,

    SUM(CAST(CASE
        WHEN inquiryCode IS NULL
          OR inquiryDescription IS NULL
        THEN 1 ELSE 0
    END AS BIGINT)) AS excluded_records

FROM edgeSource.accountEngagementHelpline

WHERE callDate >= '2023-04-01'

GROUP BY
    YEAR(callDate),
    MONTH(callDate)

ORDER BY
    call_year,
    call_month;
