-- Conditional aggregation pivot
SELECT
    payment_method_type,
    COUNT(CASE WHEN channel = 'mobile_app' THEN 1 END) AS mobile_app_count,
    SUM(CASE WHEN channel = 'mobile_app' THEN amount_usd END) AS mobile_app_volume,
    COUNT(CASE WHEN channel = 'web' THEN 1 END) AS web_count,
    SUM(CASE WHEN channel = 'web' THEN amount_usd END) AS web_volume,
    COUNT(CASE WHEN channel = 'api' THEN 1 END) AS api_count,
    SUM(CASE WHEN channel = 'api' THEN amount_usd END) AS api_volume,
    COUNT(CASE WHEN channel = 'pos' THEN 1 END) AS pos_count,
    SUM(CASE WHEN channel = 'pos' THEN amount_usd END) AS pos_volume
FROM enriched_transactions
GROUP BY payment_method_type
ORDER BY COUNT(*) DESC;
