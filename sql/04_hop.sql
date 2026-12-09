-- Sliding / hopping windows are not in the Decodable UI walkthrough but are
-- the usual next Flink SQL step after TUMBLE. Flink SQL:
--   TABLE(HOP(TABLE filtered_iot, DESCRIPTOR(ts),
--             INTERVAL '30' SECOND, INTERVAL '60' SECOND))
-- Approximation: each event is duplicated onto every 60s window whose start
-- is aligned to 30s and that covers the event time.

CREATE VIEW hop_device_metrics AS
SELECT
  datetime(
    (CAST(strftime('%s', i.ts) AS INTEGER) / 30) * 30 - s.shift_seconds,
    'unixepoch'
  ) AS window_start,
  datetime(
    (CAST(strftime('%s', i.ts) AS INTEGER) / 30) * 30 - s.shift_seconds + 60,
    'unixepoch'
  ) AS window_end,
  i.device_id,
  i.site,
  COUNT(*) AS samples,
  ROUND(AVG(i.temperature_c), 2) AS avg_temperature_c,
  MAX(i.temperature_c) AS max_temperature_c,
  MIN(i.battery_pct) AS min_battery_pct
FROM filtered_iot AS i
CROSS JOIN hop_shift AS s
WHERE CAST(strftime('%s', i.ts) AS INTEGER)
        >= (CAST(strftime('%s', i.ts) AS INTEGER) / 30) * 30 - s.shift_seconds
  AND CAST(strftime('%s', i.ts) AS INTEGER)
        <  (CAST(strftime('%s', i.ts) AS INTEGER) / 30) * 30 - s.shift_seconds + 60
GROUP BY 1, 2, 3, 4;
