# Data Quality Rules

## Completeness

Required identifiers and mandatory fields must be populated.

## Uniqueness

Business keys are deduplicated deterministically. The latest valid timestamp wins; a stable JSON tie-break is used.

## Validity

Monetary fields cannot be negative. Quantities must be positive. Timestamps must parse. Status and event-type values must belong to accepted sets.

## Referential Integrity

Orders require a valid customer ID. Payments require a valid order ID.

## Accuracy

Where a payment is joined to an order, payment amounts are aggregated by order to avoid multiplication.

## Reconciliation

`accepted + rejected + duplicate = total input`.

The data quality percentage is `accepted / total input * 100`.

