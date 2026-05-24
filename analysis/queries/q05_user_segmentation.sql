WITH user_txns AS (
    SELECT user_id, COUNT(*) AS txn_count, SUM(amount_usd) AS total_usd
    FROM enriched_transactions
    GROUP BY user_id
)
SELECT
    CASE
        WHEN txn_count > 100 THEN 'Power'
        WHEN txn_count BETWEEN 10 AND 100 THEN 'Regular'
        WHEN txn_count BETWEEN 2 AND 9 THEN 'Occasional'
        ELSE 'One-time'
    END AS segment,
    COUNT(*) AS user_count,
    SUM(total_usd) AS segment_volume,
    AVG(total_usd / txn_count) AS avg_txn_size
FROM user_txns
GROUP BY
    CASE
        WHEN txn_count > 100 THEN 'Power'
        WHEN txn_count BETWEEN 10 AND 100 THEN 'Regular'
        WHEN txn_count BETWEEN 2 AND 9 THEN 'Occasional'
        ELSE 'One-time'
    END
ORDER BY segment_volume DESC;
