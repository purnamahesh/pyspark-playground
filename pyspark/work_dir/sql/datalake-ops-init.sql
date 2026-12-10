CREATE SCHEMA IF NOT EXISTS landing;

CREATE TABLE landing.run_manifest (
    run_id INTEGER PRIMARY KEY,
    table_name VARCHAR(200),
    strategy VARCHAR(30),
    lower_bound timestamptz,
    upper_bound timestamptz,
    status VARCHAR(20),
    rows_extracted bigint,
    started_at timestamptz,
    finished_at timestamptz,
    note text
);
