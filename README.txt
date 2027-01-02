%sql
SELECT
    COUNT(*) AS total_accounts,

    COUNT_IF(
        current_account_fum_amount IS NOT NULL
    ) AS fum_available,

    COUNT_IF(
        current_account_fum_amount IS NULL
    ) AS fum_missing,

    COUNT_IF(
        current_account_fum_amount = 0
    ) AS fum_zero,

    COUNT_IF(
        current_account_fum_amount < 0
    ) AS fum_negative,

    COUNT_IF(
        total_investment_value_asof IS NULL
    ) AS investment_value_missing,

    COUNT_IF(
        investment_option_count_asof IS NULL
        OR investment_option_count_asof = 0
    ) AS no_investment_options,

    COUNT_IF(
        current_account_fum_amount IS NULL
        AND total_investment_value_asof IS NOT NULL
    ) AS fum_missing_but_investment_available,

    ROUND(SUM(current_account_fum_amount), 2)
        AS total_available_fum

FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
VERSION AS OF 31

WHERE as_of_date = DATE '2025-10-31';





%sql
WITH base AS (

    SELECT
        account_id,
        current_account_fum_amount

    FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
    VERSION AS OF 31

    WHERE as_of_date = DATE '2025-10-31'

      AND current_account_fum_amount IS NULL

),

investment_profile AS (

    SELECT
        i.accountID AS account_id,

        COUNT(*) AS total_investment_rows,

        COUNT_IF(
            i.investmentDate IS NULL
        ) AS null_date_rows,

        COUNT_IF(
            i.investmentDate > DATE '2025-10-31'
        ) AS future_rows,

        COUNT_IF(
            i.investmentDate < DATE '2025-10-01'
        ) AS older_historical_rows,

        COUNT_IF(
            i.investmentDate BETWEEN
                DATE '2025-10-01'
                AND DATE '2025-10-31'
        ) AS snapshot_month_rows,

        COUNT_IF(
            i.investmentDate BETWEEN
                DATE '2025-10-01'
                AND DATE '2025-10-31'
            AND i.`value` IS NOT NULL
            AND i.investmentCode IS NOT NULL
        ) AS month_rows_with_code_and_value,

        MAX(
            CASE
                WHEN i.investmentDate <= DATE '2025-10-31'
                THEN i.investmentDate
            END
        ) AS latest_historical_date

    FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_investments i

    INNER JOIN base b
        ON i.accountID = b.account_id

    GROUP BY i.accountID

),

classified AS (

    SELECT
        b.account_id,

        CASE

            WHEN p.account_id IS NULL
                THEN '01_NO_INVESTMENT_RECORDS'

            WHEN p.total_investment_rows = p.null_date_rows
                THEN '02_ALL_VALUATION_DATES_NULL'

            WHEN p.latest_historical_date IS NULL
                 AND p.future_rows > 0
                THEN '03_FUTURE_DATED_ONLY_NO_HISTORY'

            WHEN p.snapshot_month_rows = 0
                 AND p.older_historical_rows > 0
                THEN '04_OLDER_VALUATIONS_ONLY'

            WHEN p.snapshot_month_rows > 0
                 AND p.month_rows_with_code_and_value = 0
                THEN '05_MONTH_ROWS_MISSING_CODE_OR_VALUE'

            WHEN p.month_rows_with_code_and_value > 0
                THEN '06_MONTH_VALUATION_EXISTS_BUT_FUM_NULL'

            ELSE '07_OTHER'

        END AS missing_fum_reason

    FROM base b

    LEFT JOIN investment_profile p
        ON b.account_id = p.account_id

)

SELECT
    missing_fum_reason,

    COUNT(*) AS account_count,

    ROUND(
        COUNT(*) * 100.0 /
        SUM(COUNT(*)) OVER (),
        2
    ) AS percentage

FROM classified

GROUP BY missing_fum_reason

ORDER BY missing_fum_reason;
