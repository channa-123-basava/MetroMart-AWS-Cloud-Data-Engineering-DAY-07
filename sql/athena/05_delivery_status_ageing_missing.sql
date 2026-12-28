-- Query 5: Delivery status ageing and orders with no delivery event
WITH latest_delivery AS (
    SELECT
        order_id,
        delivery_status,
        event_timestamp,
        ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_timestamp DESC) AS rn
    FROM metromart_curated_db.delivery_events
),
ref_time AS (
    SELECT COALESCE(MAX(from_iso8601_timestamp(order_timestamp)), CURRENT_TIMESTAMP) AS as_of_ts
    FROM metromart_curated_db.orders
),
order_del AS (
    SELECT
        o.order_id,
        COALESCE(d.delivery_status, 'NO_DELIVERY_EVENT') AS delivery_status,
        CASE
            WHEN d.order_id IS NULL THEN 'MISSING_DELIVERY_EVENT'
            WHEN date_diff('hour', from_iso8601_timestamp(o.order_timestamp), from_iso8601_timestamp(d.event_timestamp)) <= 24 THEN '0-24h'
            WHEN date_diff('hour', from_iso8601_timestamp(o.order_timestamp), from_iso8601_timestamp(d.event_timestamp)) <= 72 THEN '25-72h'
            WHEN date_diff('hour', from_iso8601_timestamp(o.order_timestamp), from_iso8601_timestamp(d.event_timestamp)) <= 168 THEN '73-168h'
            ELSE '>168h'
        END AS ageing_bucket,
        ROUND(
            date_diff(
                'minute',
                from_iso8601_timestamp(o.order_timestamp),
                COALESCE(from_iso8601_timestamp(d.event_timestamp), r.as_of_ts)
            ) / 60.0, 2
        ) AS ageing_hours
    FROM metromart_curated_db.orders o
    CROSS JOIN ref_time r
    LEFT JOIN latest_delivery d ON o.order_id = d.order_id AND d.rn = 1
)
SELECT
    delivery_status,
    ageing_bucket,
    COUNT(*) AS order_count,
    ROUND(AVG(ageing_hours), 2) AS avg_ageing_hours
FROM order_del
GROUP BY delivery_status, ageing_bucket
ORDER BY order_count DESC;
