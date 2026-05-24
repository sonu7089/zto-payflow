-- Users with >20 transactions in any single hour
WITH hourly_velocity AS (
    SELECT
        user_id,
        txn_date,
        HOUR(txn_timestamp) AS txn_hour,
        COUNT(*) AS hourly_count
    FROM enriched_transactions
    GROUP BY user_id, txn_date, HOUR(txn_timestamp)
),
user_fraud AS (
    SELECT DISTINCT
        et.user_id,
        fl.label
    FROM enriched_transactions et
    JOIN fraud_labels fl ON et.txn_id = fl.txn_id
)
SELECT
    hv.user_id,
    MAX(hv.hourly_count) AS max_hourly_count,
    SUM(hv.hourly_count) AS total_daily_txns,
    MAX(CASE WHEN uf.label = 'fraud' THEN true ELSE false END) AS has_fraud_flag
FROM hourly_velocity hv
LEFT JOIN user_fraud uf ON hv.user_id = uf.user_id
WHERE hv.hourly_count > 20
GROUP BY hv.user_id;
-- Note: With sample data (30 txns), no user exceeds 20/hour.
-- Query designed for production scale.
