-- Query 3: Payment and order reconciliation
-- Identifies unmatched payments, unpaid orders, and amount mismatches.
WITH order_totals AS (
    SELECT order_id, ROUND(net_amount, 2) AS order_net_amount, order_status
    FROM metromart_curated_db.orders
),
pay_totals AS (
    SELECT
        order_id,
        COUNT(payment_id) AS payment_count,
        ROUND(SUM(CASE WHEN payment_status = 'SETTLED' THEN payment_amount ELSE 0 END), 2) AS settled_amount,
        ROUND(SUM(payment_amount), 2) AS total_payment_amount
    FROM metromart_curated_db.payments
    GROUP BY order_id
),
joined AS (
    SELECT
        COALESCE(o.order_id, p.order_id) AS order_id,
        o.order_net_amount,
        p.settled_amount,
        p.total_payment_amount,
        CASE
            WHEN o.order_id IS NULL THEN 'UNMATCHED_PAYMENT'
            WHEN p.order_id IS NULL THEN 'UNPAID_ORDER'
            WHEN ABS(COALESCE(o.order_net_amount, 0) - COALESCE(p.total_payment_amount, 0)) > 0.01 THEN 'AMOUNT_MISMATCH'
            ELSE 'MATCHED'
        END AS reconciliation_status
    FROM order_totals o
    FULL OUTER JOIN pay_totals p ON o.order_id = p.order_id
)
SELECT
    reconciliation_status,
    COUNT(*) AS record_count,
    ROUND(SUM(COALESCE(order_net_amount, 0)), 2) AS total_order_amount,
    ROUND(SUM(COALESCE(total_payment_amount, 0)), 2) AS total_payment_amount
FROM joined
GROUP BY reconciliation_status
ORDER BY record_count DESC;
