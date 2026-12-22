-- Insert or update incremental watermark metadata for a dataset in etl_watermarks.
INSERT INTO etl_watermarks (
    dataset,
    file_name,
    file_size_bytes,
    file_mtime_ns,
    last_created_at,
    rows_processed,
    updated_at
)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (dataset) DO UPDATE SET
    file_name = EXCLUDED.file_name,
    file_size_bytes = EXCLUDED.file_size_bytes,
    file_mtime_ns = EXCLUDED.file_mtime_ns,
    last_created_at = COALESCE(EXCLUDED.last_created_at, etl_watermarks.last_created_at),
    rows_processed = EXCLUDED.rows_processed,
    updated_at = EXCLUDED.updated_at;
