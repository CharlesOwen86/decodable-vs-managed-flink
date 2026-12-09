-- Video 44:48 Transformation pipelines (Decodable SQL).
-- Flink SQL:
--   INSERT INTO filtered_clickstream
--   SELECT * FROM clickstream_stream
--   WHERE user_id NOT LIKE 'bot-%'
--     AND event_type IN ('page_view', 'add_to_cart', 'purchase')
--     AND price_usd >= 0 AND quantity > 0;
-- Same map-side filters as the MSF Python/Java job.

CREATE VIEW filtered_clickstream AS
SELECT *
FROM clickstream
WHERE lower(user_id) NOT LIKE 'bot-%'
  AND event_type IN ('page_view', 'add_to_cart', 'purchase')
  AND price_usd >= 0
  AND quantity > 0;

CREATE VIEW filtered_iot AS
SELECT *
FROM iot
WHERE temperature_c >= -40
  AND temperature_c <= 85
  AND battery_pct >= 0
  AND battery_pct <= 100
  AND humidity_pct >= 0
  AND humidity_pct <= 100;

CREATE VIEW dropped_clickstream AS
SELECT
  event_id,
  CASE
    WHEN lower(user_id) LIKE 'bot-%' THEN 'bot traffic'
    WHEN event_type NOT IN ('page_view', 'add_to_cart', 'purchase') THEN 'unknown event_type'
    WHEN price_usd < 0 THEN 'negative price'
    WHEN quantity <= 0 THEN 'non-positive quantity'
    ELSE 'other'
  END AS reason
FROM clickstream
WHERE lower(user_id) LIKE 'bot-%'
   OR event_type NOT IN ('page_view', 'add_to_cart', 'purchase')
   OR price_usd < 0
   OR quantity <= 0;

CREATE VIEW dropped_iot AS
SELECT
  event_id,
  CASE
    WHEN temperature_c < -40 OR temperature_c > 85 THEN 'temperature out of range'
    WHEN battery_pct < 0 OR battery_pct > 100 THEN 'battery out of range'
    WHEN humidity_pct < 0 OR humidity_pct > 100 THEN 'humidity out of range'
    ELSE 'other'
  END AS reason
FROM iot
WHERE temperature_c < -40
   OR temperature_c > 85
   OR battery_pct < 0
   OR battery_pct > 100
   OR humidity_pct < 0
   OR humidity_pct > 100;

CREATE VIEW accepted_events AS
SELECT event_id, stream FROM filtered_clickstream
UNION ALL
SELECT event_id, stream FROM filtered_iot;
