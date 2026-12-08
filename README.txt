%sql
SELECT
    as_of_date,

    COUNT_IF(
        NOT (
            current_account_fum_amount
            <=> total_investment_value_asof
        )
    ) AS exact_mismatches,

    COUNT_IF(
        NOT (
            ROUND(current_account_fum_amount, 2)
            <=> ROUND(total_investment_value_asof, 2)
        )
    ) AS rounded_mismatches,

    COUNT_IF(
        current_account_fum_amount IS NULL
        AND total_investment_value_asof IS NOT NULL
    ) AS fum_null_only,

    COUNT_IF(
        current_account_fum_amount IS NOT NULL
        AND total_investment_value_asof IS NULL
    ) AS investment_null_only

FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_features_snapshot_start_apr2024
GROUP BY as_of_date
ORDER BY as_of_date;
