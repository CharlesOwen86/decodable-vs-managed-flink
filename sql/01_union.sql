-- Video 40:45 Creating Pipelines on Decodable.
-- Flink SQL used on same-schema sensor streams:
--   INSERT INTO all_devices_stream
--   SELECT * FROM energy_stream
--   UNION ALL
--   SELECT * FROM humidity_stream
--   UNION ALL
--   SELECT * FROM temp_stream;
-- Clickstream and IoT do not share a row type, so the union here is the
-- envelope (event_id, stream, ts) plus separate typed views per connection.

CREATE VIEW all_events AS
SELECT event_id, stream, ts FROM clickstream
UNION ALL
SELECT event_id, stream, ts FROM iot;

CREATE VIEW clickstream_stream AS
SELECT * FROM clickstream;

CREATE VIEW iot_stream AS
SELECT * FROM iot;
