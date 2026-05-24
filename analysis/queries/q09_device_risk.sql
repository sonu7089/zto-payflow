SELECT
    device_type,
    is_emulator,
    is_rooted,
    COUNT(*) AS total_txns,
    SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) AS fraud_count,
    ROUND(
        SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) * 100.0 
        / NULLIF(SUM(CASE WHEN fraud_label IS NOT NULL THEN 1 ELSE 0 END), 0), 2
    ) AS fraud_rate_pct,
    AVG(device_risk_score) AS avg_device_risk
FROM enriched_transactions
GROUP BY device_type, is_emulator, is_rooted
ORDER BY fraud_rate_pct DESC NULLS LAST;
