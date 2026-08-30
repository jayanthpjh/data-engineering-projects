-- Explicit DDL for the managed tables. The pipeline code also creates these
-- lazily (CREATE TABLE IF NOT EXISTS), but keeping DDL here documents the
-- contract and lets you provision up front.

-- ---- BRONZE ----
-- quote_events is created by Auto Loader on first run (schema inferred +
-- _rescued_data). Shown here for documentation only:
-- CREATE TABLE insurance.bronze.quote_events ( ... , _rescued_data STRING,
--   _ingest_ts TIMESTAMP, _source_file STRING ) USING DELTA;

CREATE TABLE IF NOT EXISTS insurance.bronze.claims_changes (
  claim_id STRING, op STRING, _change_ts TIMESTAMP,
  policy_id STRING, claim_type STRING, status STRING,
  reserve_amount DECIMAL(18,2), paid_amount DECIMAL(18,2), claim_opened_ts TIMESTAMP,
  _ingest_ts TIMESTAMP, _source_file STRING
) USING DELTA
COMMENT 'Append-only raw claims change feed (I/U/D). Full audit + replay source.';

CREATE TABLE IF NOT EXISTS insurance.bronze.products (
  product_code STRING, name STRING, category STRING, base_premium DECIMAL(18,2)
) USING DELTA
COMMENT 'Raw reference load, full-refresh overwrite each run.';

CREATE TABLE IF NOT EXISTS insurance.bronze.agents (
  agent_id STRING, name STRING, agency STRING, region STRING
) USING DELTA
COMMENT 'Raw reference load, full-refresh overwrite each run.';

CREATE TABLE IF NOT EXISTS insurance.bronze.policyholders (
  policy_id STRING, email STRING, date_of_birth DATE, state STRING
) USING DELTA
COMMENT 'Raw reference load, full-refresh overwrite each run. PII (email, DOB) tagged in silver, not here.';

-- ---- SILVER ----
CREATE TABLE IF NOT EXISTS insurance.silver.claims (
  claim_id STRING, policy_id STRING, claim_type STRING, status STRING,
  reserve_amount DECIMAL(18,2), paid_amount DECIMAL(18,2), claim_opened_ts TIMESTAMP,
  _change_ts TIMESTAMP, _updated_ts TIMESTAMP
) USING DELTA
COMMENT 'Current-state claim mirror produced by CDC MERGE. One row per live claim_id.';

CREATE TABLE IF NOT EXISTS insurance.silver.dim_products (
  product_code STRING, name STRING, category STRING,
  base_premium DECIMAL(18,2), _updated_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS insurance.silver.dim_agents (
  agent_id STRING, name STRING, agency STRING, region STRING,
  _updated_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS insurance.silver.dim_policyholders (
  policy_id STRING, email STRING, date_of_birth DATE, state STRING,
  _updated_ts TIMESTAMP
) USING DELTA;
ALTER TABLE insurance.silver.dim_policyholders ALTER COLUMN email COMMENT 'PII: policyholder email';
ALTER TABLE insurance.silver.dim_policyholders ALTER COLUMN date_of_birth COMMENT 'PII: policyholder date of birth';

-- silver.quote_funnel_events is built by the streaming pipeline
-- (silver_quote_funnel.py) from bronze.quote_events; shown here for
-- documentation only, not provisioned up front (schema comes from the stream):
-- CREATE TABLE insurance.silver.quote_funnel_events ( quote_id STRING,
--   product_code STRING, quote_start TIMESTAMP, quote_end TIMESTAMP,
--   quote_seconds LONG, did_select_coverage INT, did_submit_application INT,
--   did_bind INT, premium_estimate DOUBLE, _updated_ts TIMESTAMP ) USING DELTA;

-- gold tables are (re)built by their jobs with overwriteSchema.
