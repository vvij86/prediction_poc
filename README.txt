%sql
WITH f AS (
    SELECT
        TRY_CAST(account_id AS INT) AS accountID,
        TRY_CAST(fund_id AS INT) AS fundID,
        TRY_CAST(member_id AS INT) AS membernumber
    FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_v2
    VERSION AS OF 31
    WHERE as_of_date = DATE '2025-10-31'
),
d AS (
    SELECT
        accountID,
        fundID,
        membernumber,
        model_version
    FROM mer_wealth_dev.mer_wealth_mra_mlops.mlchurnoutput_provisional_dev
    WHERE monthkey = 202510
)
SELECT
    COUNT_IF(f.accountID IS NULL) AS target_only,
    COUNT_IF(d.accountID IS NULL) AS snapshot_only,
    COUNT_IF(
        f.accountID IS NOT NULL
        AND d.accountID IS NOT NULL
        AND NOT (
            f.fundID <=> d.fundID
            AND f.membernumber <=> d.membernumber
        )
    ) AS identity_conflicts,
    COUNT_IF(
        d.accountID IS NOT NULL
        AND NOT (
            d.model_version <=>
            'dev_candidate_1f2d5675c7ed478ca55cbdb5eff4f790'
        )
    ) AS model_version_conflicts
FROM f
FULL OUTER JOIN d
    ON f.accountID = d.accountID;
