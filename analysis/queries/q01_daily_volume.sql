-- Day-over-day % change using LAG window function
SELECT
    txn_date,
    COUNT(*) AS txn_count,
    SUM(amount_usd) AS total_usd_volume,
    AVG(amount_usd) AS avg_txn_size,
    LAG(COUNT(*)) OVER (ORDER BY txn_date) AS prev_day_count,
    ROUND(
        (COUNT(*) - LAG(COUNT(*)) OVER (ORDER BY txn_date)) * 100.0 
        / NULLIF(LAG(COUNT(*)) OVER (ORDER BY txn_date), 0), 2
    ) AS dod_pct_change
FROM enriched_transactions
WHERE txn_type = 'payment'  -- exclude refunds/chargebacks for volume
GROUP BY txn_date
ORDER BY txn_date;
