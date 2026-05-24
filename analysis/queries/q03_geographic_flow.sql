-- Top 10 country corridors by USD volume
SELECT
    source_country,
    dest_country,
    COUNT(*) AS txn_count,
    SUM(amount_usd) AS total_usd_amount,
    AVG(amount_usd) AS avg_usd_amount
FROM enriched_transactions
WHERE txn_type = 'payment'
GROUP BY source_country, dest_country
ORDER BY total_usd_amount DESC
LIMIT 10;
