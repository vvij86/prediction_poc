%sql
SELECT
    'LANDING' AS source_layer,
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    MIN(dateAuthorityRequested) AS earliest_date,
    MAX(dateAuthorityRequested) AS latest_date
FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_third_party_authority

UNION ALL

SELECT
    'NORMALIZED' AS source_layer,
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    MIN(dateAuthorityRequested) AS earliest_date,
    MAX(dateAuthorityRequested) AS latest_date
FROM mer_wealth_dev.mer_wealth_normalized.mscs_mrt_third_party_authority;
