SELECT
    mcc_code,
    merchant_name,
    COUNT(*) AS total_txns,
    SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) AS fraud_count,
    ROUND(
        SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 4
    ) AS fraud_rate_pct
FROM enriched_transactions
WHERE fraud_label IS NOT NULL
GROUP BY mcc_code, merchant_name
HAVING COUNT(*) > 10  -- Only MCCs with >10 labeled txns
ORDER BY fraud_rate_pct DESC;
