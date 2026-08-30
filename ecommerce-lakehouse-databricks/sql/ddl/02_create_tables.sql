-- Explicit DDL for the managed tables. The pipeline code also creates these
-- lazily (CREATE TABLE IF NOT EXISTS), but keeping DDL here documents the
-- contract and lets you provision up front.

-- ---- BRONZE ----
-- clickstream_events is created by Auto Loader on first run (schema inferred +
-- _rescued_data). Shown here for documentation only:
-- CREATE TABLE ecommerce.bronze.clickstream_events ( ... , _rescued_data STRING,
--   _ingest_ts TIMESTAMP, _source_file STRING ) USING DELTA;

CREATE TABLE IF NOT EXISTS ecommerce.bronze.orders_changes (
  order_id STRING, op STRING, _change_ts TIMESTAMP,
  user_id STRING, product_id STRING, quantity INT,
  amount DECIMAL(18,2), status STRING, order_ts TIMESTAMP,
  _ingest_ts TIMESTAMP, _source_file STRING
) USING DELTA
COMMENT 'Append-only raw orders change feed (I/U/D). Full audit + replay source.';

-- ---- SILVER ----
CREATE TABLE IF NOT EXISTS ecommerce.silver.orders (
  order_id STRING, user_id STRING, product_id STRING, quantity INT,
  amount DECIMAL(18,2), status STRING, order_ts TIMESTAMP,
  _change_ts TIMESTAMP, _updated_ts TIMESTAMP
) USING DELTA
COMMENT 'Current-state order mirror produced by CDC MERGE. One row per live order_id.';

CREATE TABLE IF NOT EXISTS ecommerce.silver.dim_products (
  product_id STRING, name STRING, category STRING,
  unit_price DECIMAL(18,2), _updated_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS ecommerce.silver.dim_users (
  user_id STRING, email STRING, country STRING,
  signup_ts TIMESTAMP, _updated_ts TIMESTAMP
) USING DELTA;
ALTER TABLE ecommerce.silver.dim_users ALTER COLUMN email COMMENT 'PII: user email';

-- gold tables are (re)built by their jobs with overwriteSchema.
