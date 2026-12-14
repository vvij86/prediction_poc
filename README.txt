SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT accountID) AS distinct_accounts,
    MIN(requestDate) AS earliest_request_date,
    MAX(requestDate) AS latest_request_date
FROM mer_wealth_dev.mer_wealth_landing_edge.accountengagementweb_ml_test;


=============

SELECT
    jobTypeDescription,
    COUNT(*) AS event_count,
    COUNT(DISTINCT accountID) AS account_count,
    MIN(requestDate) AS earliest_date,
    MAX(requestDate) AS latest_date
FROM mer_wealth_dev.mer_wealth_landing_edge.accountengagementweb_ml_test
WHERE jobTypeDescription IN (
    'MemberRISProjection',
    'BalanceRetirementProjection',
    'RISDataPass',
    'Super to Pension - Save and Close',
    'Manual Super to Pension Application',
    'Transfer Request WEB',
    'Member Transfer Consent - Accept',
    'Member Transfer Consent - Reject',
    'Transfer Request - Member Consent Transfer',
    'Front of PIN - Transfer Request',
    'Web - Asset Switch'
)
GROUP BY jobTypeDescription
ORDER BY event_count DESC;

=======

