-- Query 6: Data freshness and quality summary by source and processing run
-- Backed in AWS by Glue metadata / CloudWatch Logs or a DQ summary table in curated/metadata.
SELECT
    source,
    COUNT(DISTINCT run_id) AS run_count,
    MAX(generated_at) AS latest_run_at,
    SUM(input_records) AS total_input_records,
    SUM(accepted_records) AS total_accepted_records,
    SUM(rejected_records) AS total_rejected_records,
    SUM(duplicate_records) AS total_duplicate_records,
    SUM(late_event_count) AS total_late_events,
    ROUND(
        CASE WHEN SUM(input_records) > 0
             THEN SUM(rejected_records) * 100.0 / SUM(input_records)
             ELSE 0
        END, 4
    ) AS rejection_rate_pct
FROM metromart_curated_db.dq_history
GROUP BY source
ORDER BY source ASC;
