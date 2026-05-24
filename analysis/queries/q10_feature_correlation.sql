SELECT
    fraud_label,
    AVG(txn_amount_24h) AS avg_txn_amount_24h,
    AVG(txn_count_24h) AS avg_txn_count_24h,
    AVG(unique_merchants_24h) AS avg_unique_merchants_24h,
    AVG(CASE WHEN is_new_device THEN 1.0 ELSE 0.0 END) AS pct_new_device,
    AVG(CASE WHEN is_new_merchant THEN 1.0 ELSE 0.0 END) AS pct_new_merchant,
    AVG(CASE WHEN cross_border_flag THEN 1.0 ELSE 0.0 END) AS pct_cross_border,
    AVG(amount_vs_avg_30d) AS avg_amount_ratio,
    AVG(device_risk_score) AS avg_device_risk,
    AVG(user_risk_score) AS avg_user_risk
FROM enriched_transactions
WHERE fraud_label IS NOT NULL
GROUP BY fraud_label;
