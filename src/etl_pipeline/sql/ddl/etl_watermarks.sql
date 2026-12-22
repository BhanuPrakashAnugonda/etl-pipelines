-- DDL for incremental file and timestamp watermark store (etl_watermarks).
CREATE TABLE IF NOT EXISTS etl_watermarks (
    dataset VARCHAR PRIMARY KEY,
    file_name VARCHAR,
    file_size_bytes BIGINT,
    file_mtime_ns BIGINT,
    last_created_at TIMESTAMP,
    rows_processed BIGINT,
    updated_at TIMESTAMP
);
