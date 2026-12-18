%sql
SELECT
    paymentDescription,
    COUNT(*) AS record_count
FROM mer_wealth_dev.mer_wealth_landing_edge.mscs_mrt_account_rollover_payment
WHERE LOWER(paymentDescription) LIKE '%release%'
   OR LOWER(paymentDescription) LIKE '%authority%'
GROUP BY paymentDescription
ORDER BY record_count DESC;
