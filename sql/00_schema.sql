-- Decodable / Flink SQL analogue (video 29:00–40:45):
--   CREATE TABLE clickstream ( ... ) WITH ('connector' = 'kinesis', ...);
--   CREATE TABLE iot ( ... ) WITH ('connector' = 'kinesis', ...);
-- This file is the sqlite/duckdb stand-in for those connections plus hop offsets.

CREATE TABLE clickstream (
  event_id TEXT,
  stream TEXT,
  user_id TEXT,
  session_id TEXT,
  event_type TEXT,
  page TEXT,
  category TEXT,
  product_id TEXT,
  price_usd REAL,
  quantity INTEGER,
  country TEXT,
  device TEXT,
  ts TEXT
);

CREATE TABLE iot (
  event_id TEXT,
  stream TEXT,
  device_id TEXT,
  site TEXT,
  temperature_c REAL,
  humidity_pct REAL,
  battery_pct REAL,
  status TEXT,
  ts TEXT
);

CREATE TABLE pipeline_meta (
  window_seconds INTEGER,
  hop_slide_seconds INTEGER
);

-- HOP(size=60s, slide=30s) expansion table (k = 0, 1).
CREATE TABLE hop_shift (
  shift_seconds INTEGER
);

INSERT INTO hop_shift (shift_seconds) VALUES (0);
INSERT INTO hop_shift (shift_seconds) VALUES (30);
