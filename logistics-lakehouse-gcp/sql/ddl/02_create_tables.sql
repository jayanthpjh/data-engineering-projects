-- Explicit DDL for the managed tables. The pipeline code also creates these
-- lazily (CREATE TABLE IF NOT EXISTS), but keeping DDL here documents the
-- contract and lets you provision up front.

-- ---- BRONZE ----
-- shipment_events is created by Auto Loader on first run (schema inferred +
-- _rescued_data). Shown here for documentation only:
-- CREATE TABLE logistics.bronze.shipment_events ( ... , _rescued_data STRING,
--   _ingest_ts TIMESTAMP, _source_file STRING ) USING DELTA;

CREATE TABLE IF NOT EXISTS logistics.bronze.order_changes (
  order_id STRING, op STRING, _change_ts TIMESTAMP,
  warehouse_id STRING, customer_id STRING, status STRING,
  item_count INT, order_value DECIMAL(18,2), order_placed_ts TIMESTAMP,
  _ingest_ts TIMESTAMP, _source_file STRING
) USING DELTA
COMMENT 'Append-only raw order fulfillment change feed (I/U/D). Full audit + replay source.';

CREATE TABLE IF NOT EXISTS logistics.bronze.warehouses (
  warehouse_id STRING, name STRING, region STRING
) USING DELTA
COMMENT 'Raw reference load, full-refresh overwrite each run.';

CREATE TABLE IF NOT EXISTS logistics.bronze.carriers (
  carrier_code STRING, name STRING, service_level STRING
) USING DELTA
COMMENT 'Raw reference load, full-refresh overwrite each run.';

CREATE TABLE IF NOT EXISTS logistics.bronze.customers (
  customer_id STRING, email STRING, shipping_address STRING, region STRING
) USING DELTA
COMMENT 'Raw reference load, full-refresh overwrite each run. PII (email, address) tagged in silver, not here.';

-- ---- SILVER ----
CREATE TABLE IF NOT EXISTS logistics.silver.orders (
  order_id STRING, warehouse_id STRING, customer_id STRING, status STRING,
  item_count INT, order_value DECIMAL(18,2), order_placed_ts TIMESTAMP,
  _change_ts TIMESTAMP, _updated_ts TIMESTAMP
) USING DELTA
COMMENT 'Current-state order mirror produced by CDC MERGE. One row per live order_id.';

CREATE TABLE IF NOT EXISTS logistics.silver.dim_warehouses (
  warehouse_id STRING, name STRING, region STRING, _updated_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS logistics.silver.dim_carriers (
  carrier_code STRING, name STRING, service_level STRING, _updated_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS logistics.silver.dim_customers (
  customer_id STRING, email STRING, shipping_address STRING, region STRING,
  _updated_ts TIMESTAMP
) USING DELTA;
ALTER TABLE logistics.silver.dim_customers ALTER COLUMN email COMMENT 'PII: customer email';
ALTER TABLE logistics.silver.dim_customers ALTER COLUMN shipping_address COMMENT 'PII: customer shipping address';

-- silver.shipment_funnel_events is built by the streaming pipeline
-- (silver_shipment_funnel.py) from bronze.shipment_events; shown here for
-- documentation only, not provisioned up front (schema comes from the stream):
-- CREATE TABLE logistics.silver.shipment_funnel_events ( shipment_id STRING,
--   ship_start TIMESTAMP, ship_end TIMESTAMP, event_count LONG,
--   did_pick_up INT, did_transit INT, did_deliver INT, vehicle_id STRING,
--   carrier_code STRING, peak_temperature_c DOUBLE, rescued_event_count LONG,
--   transit_seconds LONG ) USING DELTA;

-- gold tables are (re)built by their jobs with overwriteSchema.
