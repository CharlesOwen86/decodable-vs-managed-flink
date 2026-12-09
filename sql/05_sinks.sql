-- Video sinks (Decodable connections + MSF JDBC/FileSink): PostgreSQL, S3,
-- Apache Druid, Delta Lake, Elasticsearch. Locally these are named views
-- the runner materializes as JSON under data/decodable/.
-- Decodable: one Postgres connection for append streams and another for
-- changelog/aggregation streams (called out in the companion write-up).

CREATE VIEW postgres_category_sales AS
SELECT * FROM category_sales;

CREATE VIEW postgres_page_views AS
SELECT * FROM page_views;

CREATE VIEW postgres_device_metrics AS
SELECT * FROM device_metrics;

CREATE VIEW lake_category_sales AS
SELECT * FROM category_sales;

CREATE VIEW druid_category_sales AS
SELECT
  window_start AS timestamp,
  'category_sales' AS datasource,
  category,
  purchase_count,
  units,
  gmv_usd
FROM category_sales;

CREATE VIEW search_accepted AS
SELECT event_id AS _id, stream AS _index FROM accepted_events;
