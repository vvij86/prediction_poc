%sql
WITH monthly_exits AS (
    SELECT
        LAST_DAY(CAST(exitDateRecorded AS DATE)) AS month_end,
        COUNT(*) AS exit_records,
        COUNT(DISTINCT accountID) AS exit_accounts
    FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_summary
    WHERE CAST(exitDateRecorded AS DATE)
          BETWEEN '2024-04-01' AND '2026-10-31'
    GROUP BY 1
),
monthly_payments AS (
    SELECT
        LAST_DAY(CAST(processedDate AS DATE)) AS month_end,
        COUNT(*) AS payment_records,
        COUNT(DISTINCT accountID) AS payment_accounts
    FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_rollover_payment
    WHERE CAST(processedDate AS DATE)
          BETWEEN '2024-04-01' AND '2026-10-31'
    GROUP BY 1
),
months AS (
    SELECT LAST_DAY(EXPLODE(SEQUENCE(
        DATE '2024-04-01',
        DATE '2026-10-01',
        INTERVAL 1 MONTH
    ))) AS month_end
)
SELECT
    m.month_end,
    COALESCE(e.exit_records, 0) AS exit_records,
    COALESCE(e.exit_accounts, 0) AS exit_accounts,
    COALESCE(p.payment_records, 0) AS payment_records,
    COALESCE(p.payment_accounts, 0) AS payment_accounts
FROM months m
LEFT JOIN monthly_exits e
    ON m.month_end = e.month_end
LEFT JOIN monthly_payments p
    ON m.month_end = p.month_end
ORDER BY m.month_end;
