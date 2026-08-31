-- Unity Catalog namespaces. Run once (or rely on ensure_namespaces() in code).
CREATE CATALOG IF NOT EXISTS logistics;

CREATE SCHEMA IF NOT EXISTS logistics.bronze
  COMMENT 'Raw landing: exactly what arrived, plus _rescued_data / control cols';
CREATE SCHEMA IF NOT EXISTS logistics.silver
  COMMENT 'Cleaned, conformed, current-state (CDC applied)';
CREATE SCHEMA IF NOT EXISTS logistics.gold
  COMMENT 'Business-level serving aggregates';
