-- Unity Catalog namespaces. Run once (or rely on ensure_namespaces() in code).
CREATE CATALOG IF NOT EXISTS insurance;

CREATE SCHEMA IF NOT EXISTS insurance.bronze
  COMMENT 'Raw landing: exactly what arrived, plus _rescued_data / control cols';
CREATE SCHEMA IF NOT EXISTS insurance.silver
  COMMENT 'Cleaned, conformed, current-state (CDC applied)';
CREATE SCHEMA IF NOT EXISTS insurance.gold
  COMMENT 'Business-level serving aggregates';
