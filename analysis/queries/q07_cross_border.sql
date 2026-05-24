SELECT
    CASE WHEN source_country = dest_country THEN 'Domestic' ELSE 'Cross-Border' END AS txn_type_geo,
    COUNT(*) AS txn_count,
    SUM(amount_usd) AS total_volume,
    AVG(amount_usd) AS avg_amount,
    ROUND(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS success_rate_pct,
    ROUND(
        SUM(CASE WHEN fraud_label = 'fraud' THEN 1 ELSE 0 END) * 100.0 
        / NULLIF(SUM(CASE WHEN fraud_label IS NOT NULL THEN 1 ELSE 0 END), 0), 2
    ) AS fraud_rate_pct
FROM enriched_transactions
GROUP BY CASE WHEN source_country = dest_country THEN 'Domestic' ELSE 'Cross-Border' END;
