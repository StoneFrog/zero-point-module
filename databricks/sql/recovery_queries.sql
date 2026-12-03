-- Unresolved fetch outcomes in the default catalog. Use the same date and zone
-- scope in a later missing-mode run to fetch the combinations again.
WITH latest_attempt AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY delivery_date, zone_code
        ORDER BY attempted_at DESC, batch_id DESC
    ) AS attempt_rank
    FROM energy.operations.ingestion_log
    WHERE dataset = 'entsoe_day_ahead'
)
SELECT a.delivery_date, a.zone_code, a.zone_eic, a.outcome,
       a.error_message, a.attempted_at AS last_attempt
FROM latest_attempt a
LEFT ANTI JOIN energy.bronze.entsoe_day_ahead b
    ON b.delivery_date = a.delivery_date AND b.zone_code = a.zone_code
    AND b.zone_eic = a.zone_eic AND b.document_type = 'A44'
    AND b.market_agreement_type = 'A01' AND b.request_timezone = 'Europe/Brussels'
WHERE a.attempt_rank = 1 AND a.outcome IN ('no_data', 'failed', 'fatal')
ORDER BY a.delivery_date, a.zone_code;

-- Coverage gaps for an explicit period, including dates with no logged attempt.
-- Set the date range and supply a desired_zones view with zone_code and zone_eic
-- from the mappings for the period being checked.
WITH expected AS (
    SELECT d.delivery_date, z.zone_code, z.zone_eic
    FROM (SELECT EXPLODE(SEQUENCE(DATE '2026-11-01', DATE '2026-11-30', INTERVAL 1 DAY)) AS delivery_date) d
    CROSS JOIN desired_zones z
), latest_attempt AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY delivery_date, zone_code, zone_eic
        ORDER BY attempted_at DESC, batch_id DESC
    ) AS attempt_rank
    FROM energy.operations.ingestion_log
    WHERE dataset = 'entsoe_day_ahead'
)
SELECT e.delivery_date, e.zone_code, e.zone_eic,
       COALESCE(a.outcome, 'no_logged_attempt') AS last_outcome,
       a.attempted_at AS last_attempt, a.error_message
FROM expected e
LEFT JOIN latest_attempt a
    ON a.delivery_date = e.delivery_date AND a.zone_code = e.zone_code
    AND a.zone_eic = e.zone_eic AND a.attempt_rank = 1
LEFT ANTI JOIN energy.bronze.entsoe_day_ahead b
    ON b.delivery_date = e.delivery_date AND b.zone_code = e.zone_code
    AND b.zone_eic = e.zone_eic AND b.document_type = 'A44'
    AND b.market_agreement_type = 'A01' AND b.request_timezone = 'Europe/Brussels'
ORDER BY e.delivery_date, e.zone_code;
