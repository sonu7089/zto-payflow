WITH high_risk_countries AS (
    SELECT country_code FROM (VALUES ('RU'), ('IR'), ('KP'), ('SY'), ('CU'), ('VE'), ('MM'), ('BY')) AS t(country_code)
),
hr_txns AS (
    SELECT *
    FROM enriched_transactions
    WHERE source_country IN (SELECT country_code FROM high_risk_countries)
       OR dest_country IN (SELECT country_code FROM high_risk_countries)
),
platform_avg AS (
    SELECT
        txn_date,
        AVG(amount_usd) AS platform_avg_amount,
        COUNT(*) AS platform_daily_count
    FROM enriched_transactions
    GROUP BY txn_date
)
SELECT
    hr.txn_date,
    COUNT(*) AS hr_txn_count,
    SUM(hr.amount_usd) AS hr_total_volume,
    AVG(hr.amount_usd) AS hr_avg_amount,
    COUNT(DISTINCT hr.user_id) AS hr_unique_users,
    pa.platform_avg_amount,
    ROUND(AVG(hr.amount_usd) / pa.platform_avg_amount, 2) AS vs_platform_avg
FROM hr_txns hr
JOIN platform_avg pa ON hr.txn_date = pa.txn_date
GROUP BY hr.txn_date, pa.platform_avg_amount
ORDER BY hr.txn_date;
