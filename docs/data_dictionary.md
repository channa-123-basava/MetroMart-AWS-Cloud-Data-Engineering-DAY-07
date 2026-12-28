# Data Dictionary

| Dataset | Key | Main Fields |
|---|---|---|
| orders | order_id | customer_id, product_id, channel, order_timestamp, quantity, unit_price, discount, order_status |
| payments | payment_id | order_id, payment_timestamp, payment_amount, payment_status, payment_method |
| inventory | event_id | product_id, location_id, event_timestamp, stock_change, event_type |
| deliveries | event_id | order_id, event_timestamp, delivery_status, location_id |
| customers | customer_id | city, customer_segment, email |
| stream events | event_id | event_type, event_time, ingestion_time, payload |

## Derived Fields

- `gross_amount = quantity * unit_price`
- `net_amount = gross_amount - discount`
- `order_date = date(order_timestamp)`
- `event_date = date(event_timestamp)`
- `is_late = ingestion_time - event_time > 1 hour`

Customer email is excluded from general curated analytics outputs.

