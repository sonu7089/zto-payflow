WITH txn_windows AS (
    SELECT
        user_id,
        txn_id,
        amount_usd,
        txn_timestamp,
        SUM(amount_usd) OVER (
            PARTITION BY user_id
            ORDER BY txn_timestamp
            RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW
        ) AS rolling_24h_total,
        COUNT(*) OVER (
            PARTITION BY user_id
            ORDER BY txn_timestamp
            RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW
        ) AS rolling_24h_count
    FROM enriched_transactions
    WHERE amount_usd > 0  -- exclude refunds/chargebacks
)
SELECT
    user_id,
    MAX(rolling_24h_count) AS max_24h_txn_count,
    MAX(rolling_24h_total) AS max_24h_total,
    MIN(txn_timestamp) AS window_start,
    MAX(txn_timestamp) AS window_end
FROM txn_windows
WHERE rolling_24h_count >= 3
  AND rolling_24h_total > 10000
  AND amount_usd < 10000  -- each individual under threshold
GROUP BY user_id
ORDER BY max_24h_total DESC;
