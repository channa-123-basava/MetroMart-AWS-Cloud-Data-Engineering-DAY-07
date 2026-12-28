-- Query 1: Daily net sales by channel and city (excludes plaintext customer email)
SELECT
    o.order_date,
    o.channel,
    COALESCE(c.city, 'UNKNOWN') AS city,
    COUNT(DISTINCT o.order_id) AS order_count,
    SUM(o.quantity) AS total_units,
    ROUND(SUM(o.gross_amount), 2) AS gross_sales,
    ROUND(SUM(o.discount), 2) AS total_discount,
    ROUND(SUM(o.net_amount), 2) AS net_sales
FROM metromart_curated_db.orders o
LEFT JOIN metromart_curated_db.customer_master c
    ON o.customer_id = c.customer_id
WHERE o.order_status NOT IN ('CANCELLED')
GROUP BY 1, 2, 3
ORDER BY 1 DESC, net_sales DESC;
