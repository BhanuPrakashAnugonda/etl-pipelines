-- DDL for pipeline execution audit and data lineage log (etl_run_audit).
CREATE TABLE IF NOT EXISTS etl_run_audit (
    run_id VARCHAR,
    stage VARCHAR,
    dataset VARCHAR,
    source_file VARCHAR,
    status VARCHAR,
    rows_read BIGINT,
    rows_valid BIGINT,
    rows_quarantined BIGINT,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    duration_ms BIGINT,
    error_message VARCHAR
);
