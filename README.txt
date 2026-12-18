SELECT
    account_id,
    as_of_date,
    current_account_fum_amount
FROM mer_wealth_dev.mer_wealth_mra_mlops.member_retention_qa_ground_truth_1m_2m_3m
WHERE as_of_date = '2025-12-31'
  AND current_account_fum_amount > 0
ORDER BY RAND(42)
LIMIT 5;


======

DECLARE @AccountID INT = 123456;
DECLARE @AsOfDate DATE = '2025-12-31';

DECLARE @MonthStart DATE =
    DATEFROMPARTS(YEAR(@AsOfDate), MONTH(@AsOfDate), 1);

WITH LatestValuation AS (
    SELECT
        accountID,
        MAX(investmentDate) AS latest_date
    FROM edgeSource.accountInvestments
    WHERE accountID = @AccountID
      AND investmentDate BETWEEN @MonthStart AND @AsOfDate
    GROUP BY accountID
)
SELECT
    ai.accountID,
    @AsOfDate AS as_of_date,
    lv.latest_date AS valuation_date,
    COUNT(*) AS investment_records,
    SUM(ai.[value]) AS calculated_fum
FROM edgeSource.accountInvestments ai
INNER JOIN LatestValuation lv
    ON ai.accountID = lv.accountID
   AND ai.investmentDate = lv.latest_date
GROUP BY
    ai.accountID,
    lv.latest_date;
