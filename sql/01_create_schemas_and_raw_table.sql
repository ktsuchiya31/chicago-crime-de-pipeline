-- Run once in the Redshift query editor (database: dev).
-- Note: "raw" is a reserved word in Redshift, hence the chicago_ prefix.
CREATE SCHEMA IF NOT EXISTS chicago_raw;
CREATE SCHEMA IF NOT EXISTS chicago_staging;
CREATE SCHEMA IF NOT EXISTS chicago_marts;

-- Raw landing table: every column is VARCHAR on purpose.
-- Older years contain values such as '-' in numeric fields, which make COPY fail
-- on typed columns. Casting happens in the dbt staging model instead.
-- Column order must match the CSV written by scripts/ingest_crimes.py.
CREATE TABLE IF NOT EXISTS chicago_raw.crimes (
    id                   VARCHAR(50),
    case_number          VARCHAR(50),
    date                 VARCHAR(100),
    block                VARCHAR(200),
    iucr                 VARCHAR(50),
    primary_type         VARCHAR(100),
    description          VARCHAR(200),
    location_description VARCHAR(200),
    arrest               VARCHAR(20),
    domestic             VARCHAR(20),
    beat                 VARCHAR(50),
    district             VARCHAR(50),
    ward                 VARCHAR(50),
    community_area       VARCHAR(50),
    fbi_code             VARCHAR(50),
    x_coordinate         VARCHAR(100),
    y_coordinate         VARCHAR(100),
    year                 VARCHAR(20),
    updated_on           VARCHAR(100),
    latitude             VARCHAR(100),
    longitude            VARCHAR(100)
);
