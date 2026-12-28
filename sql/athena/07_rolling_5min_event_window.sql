-- Query 7 (Advanced Extension A): Rolling 5-minute event-time windowing on stream_events
SELECT
    from_unixtime(FLOOR(to_unixtime(from_iso8601_timestamp(event_time)) / 300) * 300) AS window_start,
    COUNT(*) AS event_count,
    SUM(CASE WHEN event_type IN ('ORDER_CREATED', 'PAYMENT_CAPTURED') THEN 1 ELSE 0 END) AS revenue_event_count,
    ROUND(
        SUM(CASE WHEN event_type IN ('ORDER_CREATED', 'PAYMENT_CAPTURED') THEN COALESCE(payload_amount, 0) ELSE 0 END),
        2
    ) AS window_total_amount,
    SUM(CASE WHEN is_late_event THEN 1 ELSE 0 END) AS late_events_in_window
FROM metromart_curated_db.stream_events
GROUP BY 1
ORDER BY 1 DESC
LIMIT 50;
