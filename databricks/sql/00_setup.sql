-- Run once in the Databricks SQL editor (or a notebook with SQL cells).
-- If your workspace does not let you create a catalog (e.g. some Free Edition
-- setups), replace `gcp` everywhere with the catalog you already have
-- (often named after your workspace) and set the same name in databricks.yml.

CREATE CATALOG IF NOT EXISTS gcp COMMENT 'Greek Conflict Pulse';

CREATE SCHEMA IF NOT EXISTS gcp.ref    COMMENT 'Registries: sources, conflicts';
CREATE SCHEMA IF NOT EXISTS gcp.bronze COMMENT 'Raw data, as received';
CREATE SCHEMA IF NOT EXISTS gcp.silver COMMENT 'Cleaned, de-duplicated, enriched';
CREATE SCHEMA IF NOT EXISTS gcp.gold   COMMENT 'Aggregates for analysis and dashboards';

-- Landing zone for the poller's JSONL files, plus its state file.
CREATE VOLUME IF NOT EXISTS gcp.bronze.landing COMMENT 'JSONL written by the RSS poller';
CREATE VOLUME IF NOT EXISTS gcp.bronze.state   COMMENT 'Poller state (ETags, seen IDs)';
-- Upload config/sources.csv here (Catalog Explorer > gcp > ref > config > Upload).
CREATE VOLUME IF NOT EXISTS gcp.ref.config     COMMENT 'Copies of the registry files';
