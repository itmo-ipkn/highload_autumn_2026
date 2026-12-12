SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(toFloat64(amount)) AS amount_quantiles
FROM analytics.events
WHERE event_type IN (
    'add_to_cart',
    'purchase',
    'refund'
)
GROUP BY country
ORDER BY country;
