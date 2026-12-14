WITH params AS (
    SELECT DATE '2025-10-31' AS as_of_date
),

date_windows AS (
    SELECT
        as_of_date,
        ADD_MONTHS(as_of_date, -12) AS feature_start_date,
        DATE_SUB(as_of_date, 89) AS recent_90_start
    FROM params
),

eligible_accounts AS (
    SELECT DISTINCT
        TRY_CAST(a.accountID AS BIGINT) AS accountID
    FROM IDENTIFIER(:account_summary_table) a
    CROSS JOIN date_windows p
    WHERE CAST(a.fundJoinDate AS DATE) <= p.as_of_date

      AND a.databaseCode IN (
          'MASTA', 'MASTP', 'MASTR', 'MASTS',
          'MASTM', 'MTAPD', 'ST000', 'MASTR_AP'
      )

      AND (
          a.exitDateRecorded IS NULL
          OR CAST(a.exitDateRecorded AS DATE) > p.as_of_date
      )

      AND (
          a.dateOfDeath IS NULL
          OR CAST(a.dateOfDeath AS DATE) > p.as_of_date
      )

      AND (
          a.deathIndicatorFlag IS NULL
          OR a.deathIndicatorFlag = 0
      )
),

web_source AS (
    SELECT
        TRY_CAST(w.accountID AS BIGINT) AS accountID,
        TRIM(w.jobTypeDescription) AS jobTypeDescription,

        COALESCE(
            TRY_CAST(w.requestDate AS DATE),
            CAST(
                TRY_TO_TIMESTAMP(
                    TRIM(CAST(w.requestDate AS STRING)),
                    'd/M/yyyy'
                ) AS DATE
            )
        ) AS request_date

    FROM mer_wealth_dev.mer_wealth_landing_edge.accountengagementweb_ml_test w
),

web_base AS (
    SELECT
        w.accountID,
        w.request_date,
        w.jobTypeDescription,
        p.as_of_date,
        p.recent_90_start

    FROM web_source w

    INNER JOIN eligible_accounts ea
        ON ea.accountID = w.accountID

    CROSS JOIN date_windows p

    WHERE w.request_date >= p.feature_start_date
      AND w.request_date <= p.as_of_date
),

classified_web AS (
    SELECT
        *,

        CASE
            WHEN jobTypeDescription IN (
                'MemberRISProjection',
                'BalanceRetirementProjection',
                'RISDataPass',
                'Super to Pension - Save and Close',
                'Manual Super to Pension Application'
            )
            THEN 1 ELSE 0
        END AS retirement_planning_flag,

        CASE
            WHEN jobTypeDescription IN (
                'Transfer Request WEB',
                'Member Transfer Consent - Accept',
                'Member Transfer Consent - Reject',
                'Transfer Request - Member Consent Transfer',
                'Front of PIN - Transfer Request'
            )
            THEN 1 ELSE 0
        END AS transfer_intent_flag,

        CASE
            WHEN jobTypeDescription = 'Web - Asset Switch'
            THEN 1 ELSE 0
        END AS investment_switch_flag,

        CASE
            WHEN jobTypeDescription =
                 'Member Transfer Consent - Reject'
            THEN 1 ELSE 0
        END AS transfer_rejection_flag

    FROM web_base
)

SELECT
    accountID,
    as_of_date,

    -- 1. Retirement planning activity

    SUM(retirement_planning_flag)
        AS retirement_planning_activity_count_12m,

    SUM(
        CASE
            WHEN retirement_planning_flag = 1
             AND request_date >= recent_90_start
            THEN 1 ELSE 0
        END
    ) AS recent_retirement_planning_activity_count_90d,

    DATEDIFF(
        as_of_date,
        MAX(
            CASE WHEN retirement_planning_flag = 1
                 THEN request_date END
        )
    ) AS days_since_last_retirement_planning_activity,

    -- 2. Transfer intent activity

    SUM(transfer_intent_flag)
        AS transfer_intent_activity_count_12m,

    SUM(
        CASE
            WHEN transfer_intent_flag = 1
             AND request_date >= recent_90_start
            THEN 1 ELSE 0
        END
    ) AS recent_transfer_intent_activity_count_90d,

    DATEDIFF(
        as_of_date,
        MAX(
            CASE WHEN transfer_intent_flag = 1
                 THEN request_date END
        )
    ) AS days_since_last_transfer_intent_activity,

    -- 3. Web investment switching activity

    SUM(investment_switch_flag)
        AS investment_switch_activity_count_12m,

    SUM(
        CASE
            WHEN investment_switch_flag = 1
             AND request_date >= recent_90_start
            THEN 1 ELSE 0
        END
    ) AS recent_investment_switch_activity_count_90d,

    DATEDIFF(
        as_of_date,
        MAX(
            CASE WHEN investment_switch_flag = 1
                 THEN request_date END
        )
    ) AS days_since_last_investment_switch_activity,

    -- 4. Dedicated transfer rejection activity

    SUM(transfer_rejection_flag)
        AS transfer_rejection_count_12m,

    SUM(
        CASE
            WHEN transfer_rejection_flag = 1
             AND request_date >= recent_90_start
            THEN 1 ELSE 0
        END
    ) AS recent_transfer_rejection_count_90d,

    DATEDIFF(
        as_of_date,
        MAX(
            CASE WHEN transfer_rejection_flag = 1
                 THEN request_date END
        )
    ) AS days_since_last_transfer_rejection

FROM classified_web
GROUP BY accountID, as_of_date
ORDER BY accountID;
