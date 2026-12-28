-- Query 4: Inventory movement by product and location
SELECT
    product_id,
    location_id,
    COUNT(*) AS event_count,
    SUM(CASE WHEN stock_change > 0 THEN stock_change ELSE 0 END) AS units_in,
    SUM(CASE WHEN stock_change < 0 THEN stock_change ELSE 0 END) AS units_out,
    SUM(stock_change) AS net_stock_change
FROM metromart_curated_db.inventory_events
GROUP BY product_id, location_id
ORDER BY ABS(SUM(stock_change)) DESC, product_id ASC
LIMIT 100;
