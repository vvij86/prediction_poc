WITH parsed_dates AS (
    SELECT
        requestDate,
        CAST(
            TRY_TO_TIMESTAMP(
                TRIM(requestDate), 'd/M/yyyy'
            ) AS DATE
        ) AS request_date
    FROM mer_wealth_dev.mer_wealth_landing_edge.accountengagementweb_ml_test
)
SELECT
    COUNT(*) AS total_records,
    MIN(request_date) AS earliest_request_date,
    MAX(request_date) AS latest_request_date,
    COUNT_IF(
        requestDate IS NOT NULL
        AND request_date IS NULL
    ) AS invalid_date_count
FROM parsed_dates;
