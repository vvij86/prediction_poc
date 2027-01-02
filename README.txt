%sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    MIN(requestDate) AS earliest_request_date,
    MAX(requestDate) AS latest_request_date,

    COUNT(
        CASE
            WHEN requestDate <= DATE '2025-10-31'
            THEN 1
        END
    ) AS records_until_snapshot,

    COUNT(
        CASE
            WHEN requestDate BETWEEN
                DATE '2024-11-01' AND DATE '2025-10-31'
            THEN 1
        END
    ) AS records_in_12_month_window,

    COUNT(
        CASE
            WHEN requestDate BETWEEN
                DATE '2026-01-01' AND DATE '2026-12-31'
            THEN 1
        END
    ) AS records_in_2026

FROM mer_wealth_dev.mer_wealth_normalized
     .mscs_mrt_account_engagement_web;
