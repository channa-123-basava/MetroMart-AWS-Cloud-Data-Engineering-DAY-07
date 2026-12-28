-- Query 2: Top 10 products by net sales and quantity
SELECT
    o.product_id,
    COUNT(DISTINCT o.order_id) AS order_count,
    SUM(o.quantity) AS total_quantity,
    ROUND(SUM(o.net_amount), 2) AS total_net_sales,
    ROUND(AVG(o.unit_price), 2) AS avg_unit_price
FROM metromart_curated_db.orders o
WHERE o.order_status NOT IN ('CANCELLED')
GROUP BY o.product_id
ORDER BY total_net_sales DESC, total_quantity DESC
LIMIT 10;
