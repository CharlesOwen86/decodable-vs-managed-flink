-- Video 44:48 aggregations + MSF 1:36:28 windowed aggregates.
-- Flink SQL (Decodable):
--   INSERT INTO category_sales
--   SELECT
--     window_start, window_end, category,
--     COUNT(*) AS purchase_count,
--     SUM(quantity) AS units,
--     SUM(price_usd * quantity) AS gmv_usd
--   FROM TABLE(TUMBLE(TABLE purchases, DESCRIPTOR(ts), INTERVAL '60' SECOND))
--   GROUP BY window_start, window_end, category;
-- sqlite/duckdb: unix-epoch floor as a bounded-replay TUMBLE(60s).

CREATE VIEW category_sales AS
SELECT
  datetime((CAST(strftime('%s', ts) AS INTEGER) / 60) * 60, 'unixepoch') AS window_start,
  datetime((CAST(strftime('%s', ts) AS INTEGER) / 60) * 60 + 60, 'unixepoch') AS window_end,
  category,
  COUNT(*) AS purchase_count,
  SUM(quantity) AS units,
  ROUND(SUM(price_usd * quantity), 2) AS gmv_usd
FROM filtered_clickstream
WHERE event_type = 'purchase'
GROUP BY 1, 2, 3;

CREATE VIEW page_views AS
SELECT
  datetime((CAST(strftime('%s', ts) AS INTEGER) / 60) * 60, 'unixepoch') AS window_start,
  datetime((CAST(strftime('%s', ts) AS INTEGER) / 60) * 60 + 60, 'unixepoch') AS window_end,
  page,
  COUNT(*) AS views,
  COUNT(DISTINCT user_id) AS unique_users
FROM filtered_clickstream
WHERE event_type = 'page_view'
GROUP BY 1, 2, 3;

CREATE VIEW device_metrics AS
SELECT
  datetime((CAST(strftime('%s', ts) AS INTEGER) / 60) * 60, 'unixepoch') AS window_start,
  datetime((CAST(strftime('%s', ts) AS INTEGER) / 60) * 60 + 60, 'unixepoch') AS window_end,
  device_id,
  site,
  COUNT(*) AS samples,
  ROUND(AVG(temperature_c), 2) AS avg_temperature_c,
  MAX(temperature_c) AS max_temperature_c,
  MIN(battery_pct) AS min_battery_pct
FROM filtered_iot
GROUP BY 1, 2, 3, 4;
