-- Hourly distribution with % of daily total
WITH hourly AS (
    SELECT
        txn_date,
        HOUR(txn_timestamp) AS txn_hour,
        COUNT(*) AS hourly_count,
        SUM(amount_usd) AS hourly_volume
    FROM enriched_transactions
    GROUP BY txn_date, HOUR(txn_timestamp)
),
daily AS (
    SELECT txn_date, SUM(hourly_count) AS daily_total
    FROM hourly
    GROUP BY txn_date
)
SELECT
    h.txn_hour,
    SUM(h.hourly_count) AS total_count,
    SUM(h.hourly_volume) AS total_volume,
    ROUND(SUM(h.hourly_count) * 100.0 / SUM(d.daily_total), 2) AS pct_of_daily
FROM hourly h
JOIN daily d ON h.txn_date = d.txn_date
GROUP BY h.txn_hour
ORDER BY h.txn_hour;
